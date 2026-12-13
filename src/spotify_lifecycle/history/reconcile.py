"""Reconcile export rows with pipeline plays into one row per play.

Rules (measured on the 2026 overlap; see infra and history READMEs):

1. Export rows dedup on their natural key (ts, track, ms_played), via the row `id`.
2. Pipeline plays dedup on `play_id`. A pipeline play of the same track within
   `DOUBLE_ENTRY_S` of an earlier one is a Spotify double entry: it is kept as a `dup_of` row
   and not counted.
3. Remaining pipeline plays are matched to export rows of the same track whose timestamps are
   within `MATCH_WINDOW_S`, one to one, preserving order, maximising the number of pairs and then
   minimising the total time difference. A matched export row records the pipeline play.
4. An unmatched pipeline play within `DOUBLE_ENTRY_S` of a matched pair is a double entry of it.
5. Every other pipeline play is kept as a pipeline-only row.

`reconcile` is deterministic, so rebuilding from the same inputs gives byte-identical files, and
re-running it on a year file plus new plays equals a full rebuild.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Iterable

from spotify_lifecycle.history.rows import (
    TRACK_PREFIX,
    bare_export_row,
    is_counted,
    pacific_year,
    parse_ts,
    pipeline_event_of,
    pipeline_row,
)

MATCH_WINDOW_S = 120.0
DOUBLE_ENTRY_S = 2.0


class InvariantError(ValueError):
    """A history file or rebuild would break a storage invariant; nothing is written."""


def _seconds(ts: str) -> float:
    return parse_ts(ts).timestamp()


def sort_rows(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda r: (r["ts"], r["id"]))


def reconcile(
    export_rows: Iterable[dict[str, Any]],
    pipeline_events: Iterable[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Build canonical rows from export rows and raw pipeline events.

    Args:
        export_rows: rows from `rows.export_row` (or recovered from a year file).
        pipeline_events: raw events with `play_id`, `track_id`, `played_at`, `context`.

    Returns:
        (rows sorted by ts, report counts)
    """
    exports: dict[str, dict[str, Any]] = {}
    for row in export_rows:
        exports.setdefault(row["id"], bare_export_row(row))

    pipes: dict[str, dict[str, Any]] = {}
    for event in pipeline_events:
        if event["play_id"] not in pipes:
            pipes[event["play_id"]] = pipeline_row(event)

    report = {
        "export_rows": len(exports),
        "pipeline_plays": len(pipes),
        "matched": 0,
        "pipeline_only": 0,
        "double_entries": 0,
    }

    # Group by track. Row ids are unique per source; keep them separate.
    export_by_track: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in exports.values():
        export_by_track[row["track"]].append(row)
    pipe_by_track: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in pipes.values():
        pipe_by_track[row["track"]].append(row)

    final_id: dict[str, str] = {}  # pipeline row id -> id of the row that represents the play
    out: list[dict[str, Any]] = []

    for track, prows in pipe_by_track.items():
        prows.sort(key=lambda r: (r["ts"], r["pipeline_id"]))
        # Rule 2: double entries among pipeline plays.
        kept: list[dict[str, Any]] = []
        dups: list[dict[str, Any]] = []
        for row in prows:
            if kept and _seconds(row["ts"]) - _seconds(kept[-1]["ts"]) <= DOUBLE_ENTRY_S:
                row["dup_of"] = kept[-1]["id"]
                dups.append(row)
            else:
                kept.append(row)

        erows = sorted(export_by_track.get(track, []), key=lambda r: (r["ts"], r["id"]))
        pairs = _match(kept, erows)
        matched_pipe = {pi for pi, _ in pairs}
        claimed: list[tuple[float, str]] = []  # (time, export row id) for rule 4
        for pi, ei in pairs:
            prow, erow = kept[pi], erows[ei]
            erow["pipeline_id"] = prow["pipeline_id"]
            erow["pipeline_ts"] = prow["ts"]
            erow["ctx"] = prow.get("ctx")
            final_id[prow["id"]] = erow["id"]
            claimed.append((_seconds(erow["ts"]), erow["id"]))
            claimed.append((_seconds(prow["ts"]), erow["id"]))
            report["matched"] += 1

        for pi, prow in enumerate(kept):
            if pi in matched_pipe:
                continue
            t = _seconds(prow["ts"])
            near = [eid for (ct, eid) in claimed if abs(ct - t) <= DOUBLE_ENTRY_S]
            if near:  # Rule 4
                prow["dup_of"] = near[0]
                dups.append(prow)
            else:
                final_id[prow["id"]] = prow["id"]
                out.append(prow)
                report["pipeline_only"] += 1

        for dup in dups:
            dup["dup_of"] = final_id.get(dup["dup_of"], dup["dup_of"])
            out.append(dup)
            report["double_entries"] += 1

    out.extend(exports.values())
    rows = sort_rows(out)
    report["rows"] = len(rows)
    report["counted"] = sum(1 for r in rows if is_counted(r))
    return rows, report


def _match(prows: list[dict[str, Any]], erows: list[dict[str, Any]]) -> list[tuple[int, int]]:
    """Order-preserving one-to-one matching within the window (exact, per time cluster)."""
    if not prows or not erows:
        return []
    events = [(_seconds(r["ts"]), 0, i) for i, r in enumerate(prows)]
    events += [(_seconds(r["ts"]), 1, i) for i, r in enumerate(erows)]
    events.sort()
    pairs: list[tuple[int, int]] = []
    cluster: list[tuple[float, int, int]] = []
    for ev in events:
        if cluster and ev[0] - cluster[-1][0] > MATCH_WINDOW_S:
            pairs += _match_cluster(cluster)
            cluster = []
        cluster.append(ev)
    pairs += _match_cluster(cluster)
    return pairs


def _match_cluster(cluster: list[tuple[float, int, int]]) -> list[tuple[int, int]]:
    a = [(t, i) for t, side, i in cluster if side == 0]
    b = [(t, i) for t, side, i in cluster if side == 1]
    if not a or not b:
        return []
    n, m = len(a), len(b)
    # dp[i][j] = (pairs, -total_seconds) best for a[i:], b[j:]
    dp = [[(0, 0.0)] * (m + 1) for _ in range(n + 1)]
    for i in range(n - 1, -1, -1):
        row, nxt = dp[i], dp[i + 1]
        for j in range(m - 1, -1, -1):
            best = max(nxt[j], row[j + 1])
            d = abs(a[i][0] - b[j][0])
            if d <= MATCH_WINDOW_S:
                cand = (nxt[j + 1][0] + 1, nxt[j + 1][1] - d)
                if cand > best:
                    best = cand
            row[j] = best
    pairs, i, j = [], 0, 0
    while i < n and j < m:
        d = abs(a[i][0] - b[j][0])
        if d <= MATCH_WINDOW_S and dp[i][j] == (dp[i + 1][j + 1][0] + 1, dp[i + 1][j + 1][1] - d):
            pairs.append((a[i][1], b[j][1]))
            i, j = i + 1, j + 1
        elif dp[i][j] == dp[i + 1][j]:
            i += 1
        else:
            j += 1
    return pairs


def inputs_of(rows: Iterable[dict[str, Any]]) -> tuple[list[dict], list[dict]]:
    """Recover (export rows, pipeline events) from canonical rows, for incremental merges."""
    export_rows, events = [], []
    for row in rows:
        if row["src"] == "export":
            export_rows.append(bare_export_row(row))
        event = pipeline_event_of(row)
        if event:
            events.append(event)
    return export_rows, events


def split_by_year(rows: Iterable[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
    years: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        years[pacific_year(row["ts"])].append(row)
    return {year: sort_rows(items) for year, items in years.items()}


def check_rows(rows: list[dict[str, Any]], year: int | None = None) -> None:
    """Invariants every stored year file must satisfy."""
    ids: set[str] = set()
    pipeline_ids: set[str] = set()
    counted_ids: set[str] = set()
    for row in rows:
        if row["id"] in ids:
            raise InvariantError(f"duplicate row id {row['id']}")
        ids.add(row["id"])
        if not row["track"].startswith(TRACK_PREFIX):
            raise InvariantError(f"row {row['id']} has a non-track URI")
        if row["src"] not in ("export", "pipeline"):
            raise InvariantError(f"row {row['id']} has unknown source {row['src']!r}")
        if row["src"] == "export" and not isinstance(row.get("ms"), int):
            raise InvariantError(f"export row {row['id']} has no ms_played")
        pid = row.get("pipeline_id")
        if pid:
            if pid in pipeline_ids:
                raise InvariantError(f"pipeline play {pid[:16]} appears twice")
            pipeline_ids.add(pid)
        if year is not None and pacific_year(row["ts"]) != year:
            raise InvariantError(f"row {row['id']} at {row['ts']} is not in Pacific year {year}")
        if not row.get("dup_of"):
            counted_ids.add(row["id"])
    if year is None:  # within one year file a duplicate may point across New Year
        for row in rows:
            target = row.get("dup_of")
            if target and target not in counted_ids:
                raise InvariantError(f"row {row['id']} duplicates missing row {target}")


def check_complete(
    rows: list[dict[str, Any]],
    export_rows: Iterable[dict[str, Any]],
    pipeline_events: Iterable[dict[str, Any]],
) -> None:
    """Every input export row and every pipeline play is represented exactly once."""
    check_rows(rows)
    ids = {r["id"] for r in rows if r["src"] == "export"}
    missing = {r["id"] for r in export_rows} - ids
    if missing:
        raise InvariantError(f"{len(missing)} export rows missing, e.g. {sorted(missing)[0]}")
    present = {r["pipeline_id"] for r in rows if r.get("pipeline_id")}
    missing_p = {e["play_id"] for e in pipeline_events} - present
    if missing_p:
        raise InvariantError(f"{len(missing_p)} pipeline plays missing")


def check_superset(old: list[dict[str, Any]], new: list[dict[str, Any]]) -> None:
    """A daily merge may only add: every old row and pipeline play must survive."""
    new_ids = {r["id"] for r in new}
    lost = [r["id"] for r in old if r["id"] not in new_ids]
    if lost:
        raise InvariantError(f"merge would drop {len(lost)} rows, e.g. {lost[0]}")
    new_p = {r["pipeline_id"] for r in new if r.get("pipeline_id")}
    lost_p = [
        r["pipeline_id"] for r in old if r.get("pipeline_id") and r["pipeline_id"] not in new_p
    ]
    if lost_p:
        raise InvariantError(f"merge would drop {len(lost_p)} pipeline plays")
    if sum(map(is_counted, new)) < sum(map(is_counted, old)):
        raise InvariantError("merge would lower the number of counted plays")
