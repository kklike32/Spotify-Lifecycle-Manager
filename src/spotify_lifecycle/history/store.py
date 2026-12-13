"""S3 layout for the canonical history, in the raw events bucket.

| Key | Content |
| --- | --- |
| `history/plays/year=YYYY/plays.jsonl.gz` | canonical rows for one Pacific year |
| `history/state.json` | merge watermark and per-year counts |
| `history/catalog/tracks.jsonl.gz`, `artists.jsonl.gz` | metadata snapshot for queries |
| `imports/<export_id>/plays.jsonl.gz` | sanitized export rows, never overwritten |
| `imports/<export_id>/names.jsonl.gz` | export track names (fallback metadata) |
| `imports/<export_id>/manifest.json` | what the import did |

Writes are conditional: `If-None-Match: *` creates only, `If-Match: <etag>` replaces only the
version that was read. A failed condition raises `ConcurrentWriteError`.
"""

from __future__ import annotations

import gzip
import json
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Iterable, Optional

from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

PLAYS_PREFIX = "history/plays/"
STATE_KEY = "history/state.json"
CATALOG_PREFIX = "history/catalog/"
IMPORTS_PREFIX = "imports/"
RAW_PREFIX = "dt="
READ_WORKERS = 16


class ConcurrentWriteError(RuntimeError):
    """Another writer changed (or created) the object since it was read."""


@dataclass(frozen=True)
class RawObject:
    key: str
    last_modified: datetime
    size: int


def year_key(year: int) -> str:
    return f"{PLAYS_PREFIX}year={year}/plays.jsonl.gz"


def encode_jsonl_gz(rows: Iterable[dict[str, Any]]) -> bytes:
    """Deterministic gzip JSON lines (sorted keys, no gzip timestamp)."""
    body = "".join(json.dumps(r, sort_keys=True, separators=(",", ":")) + "\n" for r in rows)
    return gzip.compress(body.encode("utf-8"), compresslevel=9, mtime=0)


def decode_jsonl_gz(data: bytes) -> list[dict[str, Any]]:
    text = gzip.decompress(data).decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _is_precondition_failure(error: ClientError) -> bool:
    code = error.response.get("Error", {}).get("Code", "")
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in ("PreconditionFailed", "ConditionalRequestConflict") or status in (409, 412)


class HistoryStore:
    """Reads and writes the history layout. `s3` is a boto3 S3 client."""

    def __init__(self, s3: Any, bucket: str):
        self.s3 = s3
        self.bucket = bucket

    # -- generic objects -------------------------------------------------------------------

    def get(self, key: str) -> tuple[Optional[bytes], Optional[str]]:
        """Return (body, etag), or (None, None) if the key does not exist."""
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
                return None, None
            raise
        return response["Body"].read(), response["ETag"]

    def put(self, key: str, body: bytes, etag: Optional[str], content_type: str) -> str:
        """Create (`etag=None`) or replace the version with `etag`. Returns the new ETag."""
        condition = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
        try:
            response = self.s3.put_object(
                Bucket=self.bucket, Key=key, Body=body, ContentType=content_type, **condition
            )
        except ClientError as e:
            if _is_precondition_failure(e):
                raise ConcurrentWriteError(f"{key} changed since it was read") from e
            raise
        return response.get("ETag", "")

    # -- year files ------------------------------------------------------------------------

    def list_years(self) -> list[int]:
        years = []
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=PLAYS_PREFIX):
            for obj in page.get("Contents", []):
                part = obj["Key"][len(PLAYS_PREFIX) :].split("/")[0]
                if part.startswith("year=") and part[5:].isdigit():
                    years.append(int(part[5:]))
        return sorted(set(years))

    def read_year(self, year: int) -> tuple[list[dict[str, Any]], Optional[str], Optional[bytes]]:
        """Return (rows, etag, raw body); rows are empty and etag None if the file is absent."""
        body, etag = self.get(year_key(year))
        return (decode_jsonl_gz(body) if body else []), etag, body

    def read_years(
        self, years: Iterable[int]
    ) -> dict[int, tuple[list[dict], Optional[str], Optional[bytes]]]:
        years = list(years)
        with ThreadPoolExecutor(max_workers=min(READ_WORKERS, max(1, len(years)))) as pool:
            return dict(zip(years, pool.map(self.read_year, years)))

    def write_year(
        self, year: int, rows: list[dict[str, Any]], etag: Optional[str], old_body: Optional[bytes]
    ) -> bool:
        """Write a year file if its content changed. Returns True if it wrote."""
        body = encode_jsonl_gz(rows)
        if old_body is not None and body == old_body:
            return False
        self.put(year_key(year), body, etag, "application/gzip")
        return True

    # -- state -----------------------------------------------------------------------------

    def read_state(self) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        body, etag = self.get(STATE_KEY)
        return (json.loads(body) if body else None), etag

    def write_state(self, state: dict[str, Any], etag: Optional[str]) -> None:
        body = json.dumps(state, indent=2, sort_keys=True).encode("utf-8")
        self.put(STATE_KEY, body, etag, "application/json")

    # -- raw pipeline events ---------------------------------------------------------------

    def list_raw(self, from_date: Optional[date] = None) -> list[RawObject]:
        """Raw pipeline objects with their LastModified (one LIST per 1,000 keys).

        `from_date` skips partitions before that Pacific date (keys sort by date).
        """
        out: list[RawObject] = []
        paginator = self.s3.get_paginator("list_objects_v2")
        extra = {"StartAfter": f"{RAW_PREFIX}{from_date.isoformat()}"} if from_date else {}
        for page in paginator.paginate(Bucket=self.bucket, Prefix=RAW_PREFIX, **extra):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".jsonl"):
                    out.append(RawObject(obj["Key"], obj["LastModified"], obj.get("Size", 0)))
        return out

    def read_raw_events(self, keys: Iterable[str]) -> list[dict[str, Any]]:
        """Read raw JSONL objects in parallel; every object must be readable."""
        keys = list(keys)

        def read(key: str) -> list[dict[str, Any]]:
            body, _ = self.get(key)
            if body is None:
                raise FileNotFoundError(key)
            return [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]

        if not keys:
            return []
        with ThreadPoolExecutor(max_workers=min(READ_WORKERS, len(keys))) as pool:
            return [event for events in pool.map(read, keys) for event in events]

    # -- imports and catalog ---------------------------------------------------------------

    def list_import_ids(self) -> list[str]:
        ids = set()
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=IMPORTS_PREFIX):
            for obj in page.get("Contents", []):
                parts = obj["Key"].split("/")
                if len(parts) >= 3:
                    ids.add(parts[1])
        return sorted(ids)

    def read_import_names(self) -> dict[str, dict[str, str]]:
        """Fallback track names from every stored import (newest import wins)."""
        names: dict[str, dict[str, str]] = {}
        for import_id in self.list_import_ids():
            body, _ = self.get(f"{IMPORTS_PREFIX}{import_id}/names.jsonl.gz")
            for item in decode_jsonl_gz(body) if body else []:
                names[item["track"]] = item
        return names

    def write_catalog(self, name: str, rows: list[dict[str, Any]]) -> bool:
        """Replace a catalog snapshot if its content changed."""
        key = f"{CATALOG_PREFIX}{name}.jsonl.gz"
        body = encode_jsonl_gz(rows)
        old, etag = self.get(key)
        if old == body:
            return False
        self.put(key, body, etag, "application/gzip")
        return True
