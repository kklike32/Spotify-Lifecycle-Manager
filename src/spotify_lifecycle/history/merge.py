"""Daily merge of new pipeline plays into the canonical year files.

Runs inside the aggregate Lambda. It reads only raw objects written since the watermark (minus
an overlap, because merging is idempotent on `play_id`), so an outage of any length is caught up
on the next run. Each touched year is re-reconciled from its own rows plus the new plays, which
gives exactly what a full rebuild would. The watermark advances only after every touched year
file was written.

Limits, by design:
- Partitions more than `RAW_LOOKBACK_DAYS` older than the watermark are not listed. Ingest
  only rewrites recent plays there; a play first stored that late (an offline play synced weeks
  later) is picked up by the next full rebuild (`scripts/import_spotify_export.py`).
"""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from spotify_lifecycle.history.reconcile import (
    check_rows,
    check_superset,
    inputs_of,
    reconcile,
)
from spotify_lifecycle.history.rows import PACIFIC, TRACK_PREFIX, is_counted, pacific_year, parse_ts
from spotify_lifecycle.history.store import ConcurrentWriteError, HistoryStore
from spotify_lifecycle.utils.logfmt import with_fields

logger = logging.getLogger(__name__)

WATERMARK_OVERLAP = timedelta(hours=1)
RAW_LOOKBACK_DAYS = 30


@dataclass
class MergeResult:
    rows_by_year: dict[int, list[dict[str, Any]]]
    objects_read: int = 0
    plays_added: int = 0
    years_written: list[int] = field(default_factory=list)
    watermark: Optional[str] = None
    complete: bool = True  # False if a write lost a race; the next run retries

    @property
    def rows(self) -> list[dict[str, Any]]:
        return [row for year in sorted(self.rows_by_year) for row in self.rows_by_year[year]]


def summarize_years(rows_by_year: dict[int, list[dict[str, Any]]]) -> dict[str, dict[str, int]]:
    return {
        str(year): {"rows": len(rows), "counted": sum(1 for r in rows if is_counted(r))}
        for year, rows in sorted(rows_by_year.items())
    }


def merge_new_plays(store: HistoryStore) -> Optional[MergeResult]:
    """Merge raw plays newer than the watermark. Returns None if no history exists yet."""
    state, state_etag = store.read_state()
    if state is None:
        return None
    watermark = parse_ts(state["watermark"])
    since = watermark - WATERMARK_OVERLAP
    from_date = (since.astimezone(PACIFIC) - timedelta(days=RAW_LOOKBACK_DAYS)).date()

    fresh = [o for o in store.list_raw(from_date) if o.last_modified > since]
    events = store.read_raw_events(o.key for o in fresh)

    new_by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        if not str(event.get("track_id", "")).startswith(TRACK_PREFIX):
            logger.warning("skipping raw event without a track URI")
            continue
        new_by_year[pacific_year(event["played_at"])].append(event)

    years = sorted(set(store.list_years()) | set(new_by_year))
    loaded = store.read_years(years)
    result = MergeResult(rows_by_year={}, objects_read=len(fresh))

    for year in years:
        rows, etag, body = loaded[year]
        present = {r.get("pipeline_id") for r in rows if r.get("pipeline_id")}
        added = {e["play_id"]: e for e in new_by_year.get(year, []) if e["play_id"] not in present}
        if added:
            export_rows, old_events = inputs_of(rows)
            merged, _ = reconcile(export_rows, old_events + list(added.values()))
            check_rows(merged, year)
            check_superset(rows, merged)
            try:
                if store.write_year(year, merged, etag, body):
                    result.years_written.append(year)
            except ConcurrentWriteError:
                logger.warning(
                    "history year file changed during merge; retrying next run",
                    extra={"year": year},
                )
                result.complete = False
            result.plays_added += sum(map(is_counted, merged)) - sum(map(is_counted, rows))
            rows = merged
        result.rows_by_year[year] = rows

    new_watermark = max((o.last_modified for o in fresh), default=watermark)
    if result.complete and new_watermark > watermark:
        state = dict(state)
        state["watermark"] = new_watermark.astimezone(timezone.utc).isoformat()
        state["merged_at"] = datetime.now(timezone.utc).isoformat()
        state["years"] = summarize_years(result.rows_by_year)
        try:
            store.write_state(state, state_etag)
            result.watermark = state["watermark"]
        except ConcurrentWriteError:
            logger.warning("history state changed during merge; retrying next run")
            result.complete = False

    fields = {
        "objects_read": result.objects_read,
        "plays_added": result.plays_added,
        "years_written": ",".join(map(str, result.years_written)) or "none",
        "complete": result.complete,
    }
    logger.info(with_fields("history_merge_complete", fields), extra=fields)
    return result
