"""In-memory S3 client that enforces conditional writes like the real service.

Only the calls the history code uses are implemented. `If-None-Match: *` fails with 412 when the
key exists; `If-Match` fails with 412 when the ETag differs (and 404 when the key is gone).
"""

from __future__ import annotations

import hashlib
import io
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from botocore.exceptions import ClientError


def _error(code: str, status: int, operation: str) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        operation,
    )


class FakeS3:
    def __init__(self, clock: Optional[datetime] = None):
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.clock = clock or datetime(2026, 12, 1, tzinfo=timezone.utc)
        self.calls: dict[str, int] = {"get_object": 0, "put_object": 0, "list_objects_v2": 0}

    def tick(self, **delta) -> None:
        self.clock += timedelta(**delta)

    # -- object API ---------------------------------------------------------------------

    def put_object(self, Bucket, Key, Body, ContentType=None, IfMatch=None, IfNoneMatch=None):
        self.calls["put_object"] += 1
        current = self.objects.get((Bucket, Key))
        if IfNoneMatch == "*" and current is not None:
            raise _error("PreconditionFailed", 412, "PutObject")
        if IfMatch is not None:
            if current is None:
                raise _error("NoSuchKey", 404, "PutObject")
            if current["ETag"] != IfMatch:
                raise _error("PreconditionFailed", 412, "PutObject")
        body = Body if isinstance(Body, bytes) else Body.encode("utf-8")
        etag = '"' + hashlib.md5(body).hexdigest() + '"'
        self.objects[(Bucket, Key)] = {"Body": body, "ETag": etag, "LastModified": self.clock}
        return {"ETag": etag}

    def get_object(self, Bucket, Key):
        self.calls["get_object"] += 1
        obj = self.objects.get((Bucket, Key))
        if obj is None:
            raise _error("NoSuchKey", 404, "GetObject")
        return {"Body": io.BytesIO(obj["Body"]), "ETag": obj["ETag"]}

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix="", StartAfter=None, PageSize=1000):
        keys = sorted(k for (b, k) in self.objects if b == Bucket and k.startswith(Prefix))
        if StartAfter:
            keys = [k for k in keys if k > StartAfter]
        for start in range(0, max(len(keys), 1), PageSize):
            self.calls["list_objects_v2"] += 1
            page = keys[start : start + PageSize]
            yield {
                "Contents": [
                    {
                        "Key": k,
                        "LastModified": self.objects[(Bucket, k)]["LastModified"],
                        "Size": len(self.objects[(Bucket, k)]["Body"]),
                    }
                    for k in page
                ]
            }

    # -- helpers for tests --------------------------------------------------------------

    def put_raw(self, bucket: str, key: str, events: list[dict]) -> None:
        import json

        body = "".join(json.dumps(e) + "\n" for e in events).encode("utf-8")
        self.put_object(Bucket=bucket, Key=key, Body=body)
