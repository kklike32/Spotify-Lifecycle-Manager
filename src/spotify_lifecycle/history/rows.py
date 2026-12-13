"""Row format for the canonical play table.

A row is a plain dict with short keys (the table is stored as gzip JSON lines):

| key | meaning |
| --- | --- |
| `id` | 16 hex chars; stable for the same play across rebuilds |
| `ts` | end of the play, UTC, `YYYY-MM-DDTHH:MM:SS.mmmZ` |
| `track` | `spotify:track:<id>` |
| `ms` | milliseconds played; `None` for pipeline-only plays |
| `skip`, `shuffle`, `offline` | export flags (`None` when unknown) |
| `start`, `end` | export reason_start / reason_end |
| `src` | `export` or `pipeline` |
| `export_id` | export the row came from (export rows only) |
| `pipeline_id` | the pipeline `play_id` (pipeline rows, and export rows it matched) |
| `pipeline_ts`, `ctx` | the pipeline timestamp and context URI, when known |
| `dup_of` | set on a pipeline duplicate of another row; such rows are not counted |

Fields that identify the listener's network, device or private sessions are never copied out of
the export (see `DROPPED_EXPORT_FIELDS`).
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

PACIFIC = ZoneInfo("America/Los_Angeles")
MIN_PLAY_MS = 30_000
TRACK_PREFIX = "spotify:track:"

# Export fields that are never stored (privacy) or not needed (names live in the names file).
DROPPED_EXPORT_FIELDS = frozenset(
    {
        "ip_addr",
        "ip_addr_decrypted",
        "platform",
        "conn_country",
        "incognito_mode",
        "offline_timestamp",
        "user_agent_decrypted",
        "username",
    }
)


def parse_ts(value: str) -> datetime:
    """Parse an ISO timestamp (with `Z` or an offset) into an aware UTC datetime."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp without timezone: {value}")
    return parsed.astimezone(timezone.utc)


def format_ts(value: datetime) -> str:
    """Format an aware datetime as UTC with millisecond precision and a `Z` suffix."""
    if value.tzinfo is None:
        raise ValueError("naive datetime")
    utc = value.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def pacific_date(ts: str) -> date:
    """Pacific calendar day of a row timestamp."""
    return parse_ts(ts).astimezone(PACIFIC).date()


def pacific_year(ts: str) -> int:
    """Pacific year of a row timestamp; year files are partitioned by it."""
    return pacific_date(ts).year


def short_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def is_counted(row: dict[str, Any]) -> bool:
    """The counting rule: a play is a non-duplicate row with at least 30 s played.

    Pipeline rows have no `ms`; recently-played rarely reports plays under 30 s, so they count.
    """
    if row.get("dup_of"):
        return False
    ms = row.get("ms")
    return ms is None or ms >= MIN_PLAY_MS


def export_row(raw: dict[str, Any], export_id: str) -> Optional[dict[str, Any]]:
    """Convert one export record into a canonical row, or `None` if it is not a music track.

    Only whitelisted fields are copied, so anything in `DROPPED_EXPORT_FIELDS` (and any field
    Spotify adds later) never reaches storage.
    """
    uri = raw.get("spotify_track_uri") or ""
    if not uri.startswith(TRACK_PREFIX):
        return None  # podcast episodes, audiobooks and rows without a track
    ts_raw = raw["ts"]
    ms = int(raw.get("ms_played") or 0)
    return {
        "id": short_hash(f"export|{ts_raw}|{uri}|{ms}"),
        "ts": format_ts(parse_ts(ts_raw)),
        "track": uri,
        "ms": ms,
        "skip": _opt_bool(raw.get("skipped")),
        "shuffle": _opt_bool(raw.get("shuffle")),
        "offline": _opt_bool(raw.get("offline")),
        "start": raw.get("reason_start"),
        "end": raw.get("reason_end"),
        "src": "export",
        "export_id": export_id,
    }


def export_names(raw: dict[str, Any]) -> Optional[dict[str, str]]:
    """Fallback names for a track, used only when Spotify no longer returns its metadata."""
    uri = raw.get("spotify_track_uri") or ""
    if not uri.startswith(TRACK_PREFIX) or not raw.get("master_metadata_track_name"):
        return None
    return {
        "track": uri,
        "name": raw.get("master_metadata_track_name") or "",
        "artist": raw.get("master_metadata_album_artist_name") or "",
        "album": raw.get("master_metadata_album_album_name") or "",
    }


def pipeline_row(event: dict[str, Any]) -> dict[str, Any]:
    """Convert a raw pipeline event (as stored under `dt=`) into a canonical row."""
    play_id = event["play_id"]
    track = event["track_id"]
    if not track.startswith(TRACK_PREFIX):
        raise ValueError(f"not a track URI: {track}")
    return {
        "id": play_id[:16],
        "ts": format_ts(parse_ts(event["played_at"])),
        "track": track,
        "ms": None,
        "src": "pipeline",
        "pipeline_id": play_id,
        "ctx": event.get("context"),
    }


def pipeline_event_of(row: dict[str, Any]) -> Optional[dict[str, Any]]:
    """Recover the pipeline play a row carries (pipeline rows, duplicates, matched export rows)."""
    play_id = row.get("pipeline_id")
    if not play_id:
        return None
    ts = row["ts"] if row["src"] == "pipeline" else row.get("pipeline_ts")
    if not ts:
        raise ValueError(f"row {row['id']} has pipeline_id but no pipeline timestamp")
    return {
        "play_id": play_id,
        "track_id": row["track"],
        "played_at": ts,
        "context": row.get("ctx"),
    }


def bare_export_row(row: dict[str, Any]) -> dict[str, Any]:
    """An export row without anything a match added."""
    return {k: v for k, v in row.items() if k not in ("pipeline_id", "pipeline_ts", "ctx")}


def _opt_bool(value: Any) -> Optional[bool]:
    return None if value is None else bool(value)
