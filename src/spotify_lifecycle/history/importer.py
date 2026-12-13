"""Import a Spotify Extended Streaming History export and rebuild the canonical history.

A rebuild always starts from every stored export plus every raw pipeline event, so importing a
newer export replaces the years it covers instead of appending to them. Nothing is written
unless `apply_plan` is called; `build_plan` only reads.
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

from spotify_lifecycle.history.merge import summarize_years
from spotify_lifecycle.history.reconcile import (
    check_complete,
    check_rows,
    reconcile,
    split_by_year,
)
from spotify_lifecycle.history.rows import (
    DROPPED_EXPORT_FIELDS,
    export_names,
    export_row,
    is_counted,
    pacific_date,
    parse_ts,
)
from spotify_lifecycle.history.store import (
    IMPORTS_PREFIX,
    ConcurrentWriteError,
    HistoryStore,
    decode_jsonl_gz,
    encode_jsonl_gz,
    year_key,
)

logger = logging.getLogger(__name__)

EXPORT_GLOB = "Streaming_History_Audio_*.json"


@dataclass
class ExportData:
    export_id: str
    rows: list[dict[str, Any]]
    names: list[dict[str, str]]
    stats: dict[str, Any]


@dataclass
class ImportPlan:
    export: ExportData
    other_exports: dict[str, list[dict[str, Any]]]
    rows_by_year: dict[int, list[dict[str, Any]]]
    report: dict[str, int]
    watermark: Optional[datetime]
    raw_objects: int
    existing: dict[int, tuple[list[dict], Optional[str], Optional[bytes]]] = field(
        default_factory=dict
    )
    manifest: dict[str, Any] = field(default_factory=dict)


def load_export(export_dir: Path) -> ExportData:
    """Read the export's audio files. Only whitelisted fields leave this function."""
    files = sorted(export_dir.glob(EXPORT_GLOB))
    if not files:
        raise FileNotFoundError(f"no {EXPORT_GLOB} files in {export_dir}")
    records: list[dict[str, Any]] = []
    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, list):
            raise ValueError(f"{path.name} is not a JSON list")
        records.extend(data)

    last_ts = max(parse_ts(r["ts"]) for r in records)
    export_id = f"extended-{last_ts.date().isoformat()}"
    rows, names, kinds = {}, {}, Counter()
    private = 0
    for record in records:
        row = export_row(record, export_id)
        if row is None:
            kinds["episode" if record.get("spotify_episode_uri") else "other"] += 1
            continue
        kinds["track"] += 1
        private += bool(record.get("incognito_mode"))
        rows.setdefault(row["id"], row)
        name = export_names(record)
        if name:
            names[name["track"]] = name
    stats = {
        "files": [p.name for p in files],
        "records": len(records),
        "kinds": dict(kinds),
        "exact_duplicates": kinds["track"] - len(rows),
        "private_session_rows_kept": private,
        "dropped_fields": sorted(DROPPED_EXPORT_FIELDS),
        "first_ts": min(r["ts"] for r in rows.values()) if rows else None,
        "last_ts": max(r["ts"] for r in rows.values()) if rows else None,
    }
    return ExportData(
        export_id,
        sorted(rows.values(), key=lambda r: r["ts"]),
        sorted(names.values(), key=lambda n: n["track"]),
        stats,
    )


def read_local_raw(raw_dir: Path) -> tuple[list[dict[str, Any]], int, Optional[datetime]]:
    """Raw events from a local `aws s3 sync` copy (dry runs)."""
    events, files, newest = [], 0, None
    for path in sorted(raw_dir.glob("dt=*/*.jsonl")):
        files += 1
        mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
        newest = mtime if newest is None or mtime > newest else newest
        events += [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return events, files, newest


def read_s3_raw(
    store: HistoryStore, cache_dir: Optional[Path] = None
) -> tuple[list[dict[str, Any]], int, Optional[datetime]]:
    """Raw events listed from S3; objects present in `cache_dir` with the same size are read
    locally, the rest are downloaded."""
    objects = store.list_raw()
    events: list[dict[str, Any]] = []
    to_fetch = []
    for obj in objects:
        local = cache_dir / obj.key if cache_dir else None
        if local and local.is_file() and local.stat().st_size == obj.size:
            events += [json.loads(x) for x in local.read_text().splitlines() if x.strip()]
        else:
            to_fetch.append(obj.key)
    events += store.read_raw_events(to_fetch)
    newest = max((o.last_modified for o in objects), default=None)
    logger.info("raw_read", extra={"objects": len(objects), "downloaded": len(to_fetch)})
    return events, len(objects), newest


def build_plan(
    export: ExportData,
    events: list[dict[str, Any]],
    raw_objects: int,
    watermark: Optional[datetime],
    store: Optional[HistoryStore] = None,
    legacy_summaries: Optional[dict[str, int]] = None,
) -> ImportPlan:
    """Reconcile everything and describe what a write would change. Reads only."""
    other_exports: dict[str, list[dict[str, Any]]] = {}
    if store:
        for import_id in store.list_import_ids():
            if import_id == export.export_id:
                continue
            body, _ = store.get(f"{IMPORTS_PREFIX}{import_id}/plays.jsonl.gz")
            if body:
                other_exports[import_id] = decode_jsonl_gz(body)

    all_export_rows = export.rows + [r for rows in other_exports.values() for r in rows]
    rows, report = reconcile(all_export_rows, events)
    check_complete(rows, all_export_rows, events)
    rows_by_year = split_by_year(rows)
    for year, year_rows in rows_by_year.items():
        check_rows(year_rows, year)

    existing = (
        store.read_years(sorted(set(store.list_years()) | set(rows_by_year))) if store else {}
    )
    plan = ImportPlan(export, other_exports, rows_by_year, report, watermark, raw_objects, existing)
    plan.manifest = _manifest(plan, legacy_summaries)
    return plan


def _manifest(plan: ImportPlan, legacy: Optional[dict[str, int]]) -> dict[str, Any]:
    years = {}
    for year in sorted(set(plan.rows_by_year) | set(plan.existing)):
        new_rows = plan.rows_by_year.get(year, [])
        old_rows, etag, _ = plan.existing.get(year, ([], None, None))
        years[str(year)] = {
            "key": year_key(year),
            "action": "replace" if etag else ("create" if new_rows else "none"),
            "rows": len(new_rows),
            "counted": sum(map(is_counted, new_rows)),
            "counted_before": sum(map(is_counted, old_rows)),
        }
    manifest: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "export_id": plan.export.export_id,
        "export": plan.export.stats,
        "other_exports": sorted(plan.other_exports),
        "raw_objects": plan.raw_objects,
        "reconcile": plan.report,
        "years": years,
        "watermark": plan.watermark.isoformat() if plan.watermark else None,
        "invariants": "passed",
    }
    if legacy is not None:
        manifest["legacy_summaries"] = compare_with_summaries(plan.rows_by_year, legacy)
    return manifest


def compare_with_summaries(
    rows_by_year: dict[int, list[dict[str, Any]]], legacy: dict[str, int]
) -> dict[str, Any]:
    """Per-day comparison with the existing daily summaries (Pacific days)."""
    new: Counter = Counter()
    raw_days: set[str] = set()
    for rows in rows_by_year.values():
        for row in rows:
            day = str(pacific_date(row["ts"]))
            if row.get("pipeline_id"):
                raw_days.add(day)
            if is_counted(row):
                new[day] += 1
    days = sorted(legacy)
    up = [d for d in days if new[d] > legacy[d]]
    down = [d for d in days if new[d] < legacy[d]]
    return {
        "summary_days": len(days),
        "up": len(up),
        "same": len(days) - len(up) - len(down),
        "down": [{"date": d, "before": legacy[d], "after": new[d]} for d in down],
        "summary_only_days": [
            {"date": d, "plays": legacy[d]} for d in days if d not in raw_days and legacy[d]
        ],
        "plays_before": sum(legacy.values()),
        "plays_after_on_those_days": sum(new[d] for d in days),
        "plays_after_all_time": sum(new.values()),
    }


def read_local_summaries(raw_dir: Path) -> dict[str, int]:
    out = {}
    for path in raw_dir.glob("summaries/dt=*/summary.json"):
        data = json.loads(path.read_text())
        out[data["date"]] = int(data.get("total_plays", 0))
    return out


def apply_plan(plan: ImportPlan, store: HistoryStore) -> dict[str, Any]:
    """Write the import. Order: export archive, year files, then state (with the watermark).

    Each object is written conditionally; if anything changed since `build_plan` read it, a
    ConcurrentWriteError stops the run before the state moves.
    """
    for year in sorted(set(plan.existing) - set(plan.rows_by_year)):
        if plan.existing[year][0]:
            raise ConcurrentWriteError(f"year {year} exists but the rebuild has no rows for it")

    written: list[str] = []
    prefix = f"{IMPORTS_PREFIX}{plan.export.export_id}/"
    for name, body, content_type in (
        ("plays.jsonl.gz", encode_jsonl_gz(plan.export.rows), "application/gzip"),
        ("names.jsonl.gz", encode_jsonl_gz(plan.export.names), "application/gzip"),
    ):
        existing, _ = store.get(prefix + name)
        if existing is None:
            store.put(prefix + name, body, None, content_type)
            written.append(prefix + name)
        elif existing != body:
            raise ConcurrentWriteError(f"{prefix}{name} exists with different content")

    for year, rows in sorted(plan.rows_by_year.items()):
        _, etag, old_body = plan.existing.get(year, ([], None, None))
        if store.write_year(year, rows, etag, old_body):
            written.append(year_key(year))

    state, state_etag = store.read_state()
    watermark = plan.watermark or datetime.now(timezone.utc)
    if state and parse_ts(state["watermark"]) > watermark:
        watermark = parse_ts(state["watermark"])
    new_state = dict(state or {})
    new_state.update(
        {
            "watermark": watermark.astimezone(timezone.utc).isoformat(),
            "imported_at": datetime.now(timezone.utc).isoformat(),
            "imports": sorted(set((state or {}).get("imports", [])) | {plan.export.export_id}),
            "years": summarize_years(plan.rows_by_year),
        }
    )
    store.write_state(new_state, state_etag)
    written.append("history/state.json")

    manifest_key = prefix + "manifest.json"
    manifest = dict(plan.manifest, written=written)
    body = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    _, manifest_etag = store.get(manifest_key)
    store.put(manifest_key, body, manifest_etag, "application/json")
    written.append(manifest_key)
    return manifest


def describe(manifest: dict[str, Any]) -> Iterable[str]:
    """Human-readable lines for the console."""
    e, r = manifest["export"], manifest["reconcile"]
    yield f"Export {manifest['export_id']}: {e['records']} records in {len(e['files'])} files"
    yield (
        f"  music rows {e['kinds'].get('track', 0)}, exact duplicates {e['exact_duplicates']}, "
        f"excluded non-music {sum(v for k, v in e['kinds'].items() if k != 'track')}, "
        f"private-session rows kept {e['private_session_rows_kept']}"
    )
    yield f"  fields never stored: {', '.join(e['dropped_fields'])}"
    yield f"Raw pipeline objects read: {manifest['raw_objects']}"
    yield (
        f"Reconcile: {r['pipeline_plays']} pipeline plays, {r['matched']} matched to export rows, "
        f"{r['pipeline_only']} pipeline-only, {r['double_entries']} double entries; "
        f"{r['rows']} rows, {r['counted']} counted plays"
    )
    yield "Year files:"
    for year, info in manifest["years"].items():
        yield (
            f"  {year}: {info['action']:7s} rows {info['rows']:6d} counted {info['counted']:6d} "
            f"(before {info['counted_before']})"
        )
    legacy = manifest.get("legacy_summaries")
    if legacy:
        yield (
            f"Against existing daily summaries ({legacy['summary_days']} days): "
            f"{legacy['up']} up, {legacy['same']} same, {len(legacy['down'])} down; "
            f"{legacy['plays_before']} -> {legacy['plays_after_on_those_days']} plays on those days"
        )
        for d in legacy["down"]:
            yield f"  down {d['date']}: {d['before']} -> {d['after']}"
        for d in legacy["summary_only_days"]:
            yield f"  summary only, no raw events: {d['date']} ({d['plays']} plays)"
        yield f"All-time counted plays after import: {legacy['plays_after_all_time']}"
    yield f"Watermark: {manifest['watermark']}"
    yield f"Invariants: {manifest['invariants']}"
