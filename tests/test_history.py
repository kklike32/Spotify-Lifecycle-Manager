"""Tests for the canonical history: row format, reconciliation, storage and the daily merge."""

import gzip
import json
import random
from datetime import datetime, timedelta, timezone

import pytest
from mocks.fake_s3 import FakeS3

from spotify_lifecycle.history.merge import merge_new_plays
from spotify_lifecycle.history.reconcile import (
    InvariantError,
    check_complete,
    check_rows,
    check_superset,
    inputs_of,
    reconcile,
    split_by_year,
)
from spotify_lifecycle.history.rows import (
    DROPPED_EXPORT_FIELDS,
    export_row,
    format_ts,
    is_counted,
    pacific_date,
    pacific_year,
    parse_ts,
    pipeline_row,
)
from spotify_lifecycle.history.store import (
    ConcurrentWriteError,
    HistoryStore,
    encode_jsonl_gz,
    year_key,
)
from spotify_lifecycle.utils.hashing import make_play_id

A = "spotify:track:aaaaaaaaaaaaaaaaaaaaaa"
B = "spotify:track:bbbbbbbbbbbbbbbbbbbbbb"
BUCKET = "raw"


def raw_export(ts: str, track: str = A, ms: int = 200_000, **extra) -> dict:
    record = {
        "ts": ts,
        "spotify_track_uri": track,
        "ms_played": ms,
        "skipped": False,
        "shuffle": True,
        "offline": False,
        "reason_start": "trackdone",
        "reason_end": "trackdone",
        "master_metadata_track_name": "Song",
        "master_metadata_album_artist_name": "Artist",
        "master_metadata_album_album_name": "Album",
        "ip_addr": "203.0.113.9",
        "platform": "ios",
        "conn_country": "US",
        "incognito_mode": True,
        "offline_timestamp": 1_700_000_000,
    }
    record.update(extra)
    return record


def ex(ts: str, track: str = A, ms: int = 200_000) -> dict:
    return export_row(raw_export(ts, track, ms), "extended-test")


def ev(ts: str, track: str = A, context: str | None = None) -> dict:
    played_at = parse_ts(ts)
    return {
        "play_id": make_play_id(played_at, track),
        "track_id": track,
        "played_at": played_at.isoformat(),
        "user_id": "u",
        "context": context,
        "version": "1.0.0",
    }


def at(base: str, seconds: float) -> str:
    return format_ts(parse_ts(base) + timedelta(seconds=seconds))


T0 = "2026-05-01T18:00:00Z"


# -- rows ------------------------------------------------------------------------------


class TestRows:
    def test_export_row_keeps_only_whitelisted_fields(self):
        row = ex(T0)
        stored = json.dumps(row)
        for field in DROPPED_EXPORT_FIELDS:
            assert field not in row
        for secret in ("203.0.113.9", "ios", '"US"', "1700000000"):
            assert secret not in stored
        assert "incognito" not in stored and "Song" not in stored
        assert row["ts"] == "2026-05-01T18:00:00.000Z" and row["ms"] == 200_000

    def test_private_session_rows_are_kept_and_counted(self):
        assert is_counted(ex(T0))

    def test_non_music_rows_are_excluded(self):
        episode = raw_export(T0, track=None)
        episode["spotify_episode_uri"] = "spotify:episode:x"
        assert export_row(episode, "e") is None

    def test_export_id_is_stable_and_depends_on_natural_key(self):
        assert ex(T0)["id"] == ex(T0)["id"]
        assert ex(T0)["id"] != ex(T0, ms=199_999)["id"]

    def test_pipeline_row_uses_stored_play_id(self):
        event = ev(T0)
        row = pipeline_row(event)
        assert row["pipeline_id"] == event["play_id"] and row["id"] == event["play_id"][:16]

    def test_counting_rule(self):
        assert not is_counted(ex(T0, ms=29_999))
        assert is_counted(ex(T0, ms=30_000))
        assert is_counted(pipeline_row(ev(T0)))
        assert not is_counted({**pipeline_row(ev(T0)), "dup_of": "x"})

    def test_pacific_year_at_new_year(self):
        # 18:00 Pacific on 31 Dec is already 1 Jan in UTC
        assert pacific_year("2027-01-01T02:00:00.000Z") == 2026
        assert pacific_year("2027-01-01T08:00:00.000Z") == 2027

    def test_pacific_date_across_dst(self):
        # 23:30 PST on 7 Mar and 23:30 PDT on 8 Mar 2026 (DST starts 8 Mar)
        assert str(pacific_date("2026-03-08T07:30:00.000Z")) == "2026-03-07"
        assert str(pacific_date("2026-03-09T06:30:00.000Z")) == "2026-03-08"


# -- reconcile -------------------------------------------------------------------------


class TestReconcile:
    def test_pipeline_play_matches_export_row(self):
        rows, report = reconcile([ex(T0)], [ev(at(T0, 3))])
        assert report["matched"] == 1 and report["counted"] == 1 and len(rows) == 1
        assert rows[0]["src"] == "export" and rows[0]["pipeline_id"]

    def test_replays_match_in_order_not_greedily(self):
        # Greedy closest-first would pair 50<->90 and leave two plays unmatched.
        exports = [ex(T0), ex(at(T0, 90))]
        events = [ev(at(T0, 50)), ev(at(T0, 200))]
        rows, report = reconcile(exports, events)
        assert report["matched"] == 2 and report["pipeline_only"] == 0
        assert report["counted"] == 2

    def test_play_outside_window_is_pipeline_only(self):
        rows, report = reconcile([ex(T0)], [ev(at(T0, 121))])
        assert report["matched"] == 0 and report["pipeline_only"] == 1 and report["counted"] == 2

    def test_other_track_never_matches(self):
        _, report = reconcile([ex(T0, track=B)], [ev(at(T0, 1))])
        assert report["matched"] == 0

    def test_double_entry_among_pipeline_plays(self):
        rows, report = reconcile([], [ev(T0), ev(at(T0, 1.1))])
        assert report["double_entries"] == 1 and report["counted"] == 1

    def test_double_entry_next_to_a_matched_pair(self):
        # Export row at T0; Spotify reported the play twice, 3.0 s and 4.2 s after it.
        rows, report = reconcile([ex(T0)], [ev(at(T0, 3.0)), ev(at(T0, 4.2))])
        assert report["matched"] == 1 and report["double_entries"] == 1
        dup = next(r for r in rows if r.get("dup_of"))
        assert dup["dup_of"] == ex(T0)["id"] and report["counted"] == 1

    def test_two_devices_overlapping_are_both_counted(self):
        _, report = reconcile([ex(T0), ex(at(T0, 60), track=B)], [])
        assert report["counted"] == 2

    def test_short_export_row_wins_over_pipeline(self):
        _, report = reconcile([ex(T0, ms=12_000)], [ev(at(T0, 2))])
        assert report["matched"] == 1 and report["counted"] == 0

    def test_exact_duplicate_export_rows_collapse(self):
        _, report = reconcile([ex(T0), ex(T0)], [])
        assert report["export_rows"] == 1

    def test_complete_and_unique(self):
        exports = [ex(at(T0, 300 * i)) for i in range(5)]
        events = [ev(at(T0, 300 * i + 2)) for i in range(0, 5, 2)] + [ev(at(T0, 5000))]
        rows, _ = reconcile(exports, events)
        check_complete(rows, exports, events)

    def test_invariants_reject_duplicates(self):
        row = ex(T0)
        with pytest.raises(InvariantError):
            check_rows([row, dict(row)])
        p = pipeline_row(ev(T0))
        with pytest.raises(InvariantError):
            check_rows([p, {**ex(at(T0, 9)), "pipeline_id": p["pipeline_id"], "pipeline_ts": T0}])

    def test_invariants_reject_wrong_year(self):
        with pytest.raises(InvariantError):
            check_rows([ex("2027-01-01T02:00:00Z")], 2027)

    def test_incremental_merge_equals_full_rebuild(self):
        rng = random.Random(7)
        tracks = [A, B, "spotify:track:cccccccccccccccccccccc"]
        exports, events = [], []
        t = parse_ts(T0)
        for _ in range(400):
            t += timedelta(seconds=rng.choice([20, 45, 95, 180, 200, 3600]))
            track = rng.choice(tracks)
            exports.append(ex(format_ts(t), track, rng.choice([5_000, 40_000, 200_000])))
            if rng.random() < 0.8:
                events.append(ev(format_ts(t + timedelta(seconds=rng.uniform(0, 6))), track))
            if rng.random() < 0.05:
                events.append(ev(format_ts(t + timedelta(seconds=rng.uniform(6.5, 7.5))), track))
        full, _ = reconcile(exports, events)
        first, _ = reconcile(exports, events[:250])
        export_rows, old_events = inputs_of(first)
        merged, _ = reconcile(export_rows, old_events + events[250:])
        assert merged == full
        again, _ = reconcile(*inputs_of(merged))
        assert again == merged

    def test_split_by_year_uses_pacific_time(self):
        rows, _ = reconcile([ex("2027-01-01T02:00:00Z"), ex("2027-01-02T02:00:00Z")], [])
        years = split_by_year(rows)
        assert sorted(years) == [2026, 2027]
        for year, year_rows in years.items():
            check_rows(year_rows, year)

    def test_superset_check(self):
        rows, _ = reconcile([ex(T0)], [ev(at(T0, 500))])
        check_superset(rows, rows)
        with pytest.raises(InvariantError):
            check_superset(rows, rows[:1])


# -- store -----------------------------------------------------------------------------


class TestStore:
    def test_create_only_and_replace_only_if_unchanged(self):
        store = HistoryStore(FakeS3(), BUCKET)
        etag = store.put("k", b"one", None, "text/plain")
        with pytest.raises(ConcurrentWriteError):
            store.put("k", b"two", None, "text/plain")  # create-only
        store.put("k", b"two", etag, "text/plain")
        with pytest.raises(ConcurrentWriteError):
            store.put("k", b"three", etag, "text/plain")  # stale ETag

    def test_year_file_round_trip_and_skip_unchanged(self):
        s3 = FakeS3()
        store = HistoryStore(s3, BUCKET)
        rows, _ = reconcile([ex(T0)], [])
        assert store.write_year(2026, rows, None, None)
        read, etag, body = store.read_year(2026)
        assert read == rows
        puts = s3.calls["put_object"]
        assert not store.write_year(2026, rows, etag, body)
        assert s3.calls["put_object"] == puts

    def test_encoding_is_deterministic(self):
        rows, _ = reconcile([ex(T0)], [])
        assert encode_jsonl_gz(rows) == encode_jsonl_gz(json.loads(json.dumps(rows)))
        assert gzip.decompress(encode_jsonl_gz(rows)).count(b"\n") == 1


# -- daily merge -----------------------------------------------------------------------


def seeded_store(watermark: datetime) -> tuple[FakeS3, HistoryStore]:
    s3 = FakeS3(clock=watermark)
    store = HistoryStore(s3, BUCKET)
    rows, _ = reconcile([ex("2026-11-01T18:00:00Z")], [])
    for year, year_rows in split_by_year(rows).items():
        store.write_year(year, year_rows, None, None)
    store.write_state({"watermark": watermark.isoformat()}, None)
    return s3, store


class TestMerge:
    def test_no_history_means_legacy_path(self):
        assert merge_new_plays(HistoryStore(FakeS3(), BUCKET)) is None

    def test_new_plays_are_added_and_watermark_advances(self):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        s3, store = seeded_store(start)
        s3.tick(hours=3)
        s3.put_raw(BUCKET, "dt=2026-11-30/events_x.jsonl", [ev("2026-12-01T02:00:00Z")])
        result = merge_new_plays(store)
        assert result.plays_added == 1 and result.complete
        state, _ = store.read_state()
        assert parse_ts(state["watermark"]) == start + timedelta(hours=3)
        rows, _, _ = store.read_year(2026)
        assert sum(map(is_counted, rows)) == 2
        # Running again changes nothing
        assert merge_new_plays(store).plays_added == 0

    def test_long_outage_is_caught_up(self):
        start = datetime(2026, 11, 1, tzinfo=timezone.utc)
        s3, store = seeded_store(start)
        for day in range(20):  # 20 days of plays, aggregate never ran
            s3.tick(days=1)
            ts = (start + timedelta(days=day, hours=20)).isoformat()
            s3.put_raw(BUCKET, f"dt=2026-11-{day + 1:02d}/events_{day}.jsonl", [ev(ts)])
        result = merge_new_plays(store)
        assert result.plays_added == 20

    def test_late_write_into_old_partition_is_picked_up(self):
        start = datetime(2026, 12, 10, tzinfo=timezone.utc)
        s3, store = seeded_store(start)
        s3.tick(hours=1, minutes=5)
        s3.put_raw(BUCKET, "dt=2026-11-28/events_late.jsonl", [ev("2026-11-28T20:00:00Z")])
        assert merge_new_plays(store).plays_added == 1

    def test_already_merged_objects_are_not_reread(self):
        start = datetime(2026, 12, 10, tzinfo=timezone.utc)
        s3, store = seeded_store(start)
        s3.put_raw(BUCKET, "dt=2026-12-01/events_old.jsonl", [ev("2026-12-01T20:00:00Z")])
        s3.clock = start - timedelta(days=3)  # written long before the watermark
        s3.objects[(BUCKET, "dt=2026-12-01/events_old.jsonl")]["LastModified"] = s3.clock
        assert merge_new_plays(store).objects_read == 0

    def test_new_year_plays_go_to_their_pacific_year(self):
        start = datetime(2027, 1, 1, 9, tzinfo=timezone.utc)
        s3, store = seeded_store(start)
        s3.tick(hours=2)
        s3.put_raw(
            BUCKET,
            "dt=2026-12-31/events_ny.jsonl",
            [ev("2027-01-01T02:00:00Z"), ev("2027-01-01T09:30:00Z", track=B)],
        )
        result = merge_new_plays(store)
        assert result.plays_added == 2
        assert sum(map(is_counted, store.read_year(2026)[0])) == 2
        assert sum(map(is_counted, store.read_year(2027)[0])) == 1

    def test_concurrent_change_keeps_watermark(self, monkeypatch):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        s3, store = seeded_store(start)
        s3.tick(hours=3)
        s3.put_raw(BUCKET, "dt=2026-11-30/events_x.jsonl", [ev("2026-12-01T02:00:00Z")])
        original = store.read_years

        def read_then_someone_writes(years):
            loaded = original(years)
            s3.put_object(Bucket=BUCKET, Key=year_key(2026), Body=b"changed by another writer")
            return loaded

        monkeypatch.setattr(store, "read_years", read_then_someone_writes)
        result = merge_new_plays(store)
        assert not result.complete
        state, _ = store.read_state()
        assert parse_ts(state["watermark"]) == start
