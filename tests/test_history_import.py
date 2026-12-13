"""Tests for the export import (dry run, write, re-run) and aggregate in history mode."""

import json
import math
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from mocks.fake_s3 import FakeS3

from spotify_lifecycle.history.importer import (
    apply_plan,
    build_plan,
    compare_with_summaries,
    load_export,
    read_local_raw,
    read_s3_raw,
)
from spotify_lifecycle.history.reconcile import split_by_year
from spotify_lifecycle.history.rows import PACIFIC, format_ts, is_counted, parse_ts
from spotify_lifecycle.history.store import ConcurrentWriteError, HistoryStore
from spotify_lifecycle.pipeline.aggregate import build_dashboard_data, summaries_from_rows
from spotify_lifecycle.storage.dynamo import DynamoDBClient
from spotify_lifecycle.utils.hashing import make_play_id

BUCKET = "raw"
A = "spotify:track:aaaaaaaaaaaaaaaaaaaaaa"
B = "spotify:track:bbbbbbbbbbbbbbbbbbbbbb"


def export_record(ts: str, track: str = A, ms: int = 200_000) -> dict:
    return {
        "ts": ts,
        "spotify_track_uri": track,
        "ms_played": ms,
        "skipped": False,
        "shuffle": True,
        "offline": False,
        "reason_start": "trackdone",
        "reason_end": "trackdone",
        "master_metadata_track_name": "Song " + track[-1],
        "master_metadata_album_artist_name": "Artist",
        "master_metadata_album_album_name": "Album",
        "ip_addr": "203.0.113.9",
        "platform": "android",
        "conn_country": "US",
        "incognito_mode": False,
        "offline_timestamp": None,
    }


def raw_event(ts: str, track: str = A) -> dict:
    played_at = parse_ts(ts)
    return {
        "play_id": make_play_id(played_at, track),
        "track_id": track,
        "played_at": played_at.isoformat(),
        "user_id": "u",
        "context": None,
        "version": "1.0.0",
    }


@pytest.fixture
def export_dir(tmp_path: Path) -> Path:
    folder = tmp_path / "export"
    folder.mkdir()
    records = [
        export_record("2025-06-01T18:00:00Z"),
        export_record("2025-06-01T18:00:00Z"),  # exact duplicate
        export_record("2026-01-05T18:00:00Z", B),
        export_record("2026-01-05T18:03:30Z", A, ms=10_000),
        {
            **export_record("2026-01-06T18:00:00Z"),
            "spotify_track_uri": None,
            "spotify_episode_uri": "spotify:episode:x",
        },
    ]
    (folder / "Streaming_History_Audio_2025-2026.json").write_text(json.dumps(records))
    (folder / "Streaming_History_Video_2026.json").write_text(
        json.dumps([export_record("2026-01-07T18:00:00Z")])
    )
    return folder


def s3_with_raw(events_by_key: dict[str, list[dict]]) -> tuple[FakeS3, HistoryStore]:
    s3 = FakeS3()
    for key, events in events_by_key.items():
        s3.put_raw(BUCKET, key, events)
    return s3, HistoryStore(s3, BUCKET)


class TestImport:
    def test_load_export_sanitizes_and_counts(self, export_dir):
        data = load_export(export_dir)
        assert data.export_id == "extended-2026-01-06"
        assert len(data.rows) == 3 and data.stats["exact_duplicates"] == 1
        assert data.stats["kinds"] == {"track": 4, "episode": 1}
        stored = json.dumps(data.rows)
        assert "203.0.113.9" not in stored and "android" not in stored and "US" not in stored

    def test_dry_run_writes_nothing(self, export_dir):
        s3, store = s3_with_raw(
            {"dt=2026-01-05/events_1.jsonl": [raw_event("2026-01-05T18:00:03Z", B)]}
        )
        before = dict(s3.objects)
        events, n, wm = read_s3_raw(store)
        plan = build_plan(load_export(export_dir), events, n, wm, store)
        assert s3.objects == before
        assert plan.report["matched"] == 1
        assert plan.manifest["years"]["2025"]["action"] == "create"

    def test_write_then_rerun_is_a_no_op(self, export_dir):
        s3, store = s3_with_raw(
            {
                "dt=2026-01-05/events_1.jsonl": [raw_event("2026-01-05T18:00:03Z", B)],
                "dt=2026-02-01/events_2.jsonl": [raw_event("2026-02-01T20:00:00Z", B)],
            }
        )
        export = load_export(export_dir)
        events, n, wm = read_s3_raw(store)
        manifest = apply_plan(build_plan(export, events, n, wm, store), store)
        assert "history/state.json" in manifest["written"]
        archive = s3.objects[(BUCKET, "imports/extended-2026-01-06/plays.jsonl.gz")]["Body"]
        assert b"203.0.113.9" not in archive and b"incognito" not in archive
        state, _ = store.read_state()
        assert state["watermark"] == wm.isoformat()
        rows26, _, _ = store.read_year(2026)
        assert sum(map(is_counted, rows26)) == 2  # B matched once, B pipeline-only; A < 30 s

        events, n, wm = read_s3_raw(store)
        second = apply_plan(build_plan(export, events, n, wm, store), store)
        assert not any(k.startswith("history/plays/") for k in second["written"])
        assert not any(k.endswith("plays.jsonl.gz") for k in second["written"])

    def test_archive_with_different_content_stops_the_write(self, export_dir):
        s3, store = s3_with_raw({})
        export = load_export(export_dir)
        s3.put_object(Bucket=BUCKET, Key=f"imports/{export.export_id}/plays.jsonl.gz", Body=b"x")
        plan = build_plan(export, [], 0, None, store)
        with pytest.raises(ConcurrentWriteError):
            apply_plan(plan, store)
        assert (BUCKET, "history/state.json") not in s3.objects

    def test_offline_reader_and_summary_comparison(self, export_dir, tmp_path):
        raw = tmp_path / "raw"
        (raw / "dt=2026-01-05").mkdir(parents=True)
        (raw / "dt=2026-01-05/events_1.jsonl").write_text(
            json.dumps(raw_event("2026-01-05T18:00:03Z", B)) + "\n"
        )
        events, files, _ = read_local_raw(raw)
        assert files == 1 and len(events) == 1
        plan = build_plan(load_export(export_dir), events, files, None)
        legacy = {"2026-01-05": 2, "2025-12-28": 5}
        comparison = compare_with_summaries(plan.rows_by_year, legacy)
        assert comparison["down"] == [
            {"date": "2025-12-28", "before": 5, "after": 0},
            {"date": "2026-01-05", "before": 2, "after": 1},
        ]
        assert comparison["summary_only_days"] == [{"date": "2025-12-28", "plays": 5}]


# -- aggregate in history mode -----------------------------------------------------------


class FakeDynamoResource:
    """Answers BatchGetItem from dicts and counts calls."""

    def __init__(self, tables: dict[str, dict[str, dict]]):
        self.tables = tables
        self.batch_calls = 0

    def batch_get_item(self, RequestItems):
        self.batch_calls += 1
        ((table, request),) = RequestItems.items()
        assert len(request["Keys"]) <= 100
        items = []
        for key in request["Keys"]:
            ((name, value),) = key.items()
            item = self.tables[table].get(value)
            if item:
                items.append({name: value, **item})
        return {"Responses": {table: items}, "UnprocessedKeys": {}}


def dynamo_with(
    tracks: dict[str, dict], artists: dict[str, dict]
) -> tuple[DynamoDBClient, FakeDynamoResource]:
    client = DynamoDBClient.__new__(DynamoDBClient)
    client.dynamodb = FakeDynamoResource({"tracks": tracks, "artists": artists})
    client.client = MagicMock()
    client.query_plays_by_date_range = MagicMock(return_value=[])
    return client, client.dynamodb


def history_store_with(rows: list[dict], s3: FakeS3 | None = None) -> tuple[FakeS3, HistoryStore]:
    s3 = s3 or FakeS3(clock=datetime.now(timezone.utc))
    store = HistoryStore(s3, BUCKET)
    for year, year_rows in split_by_year(rows).items():
        store.write_year(year, year_rows, None, None)
    store.write_state({"watermark": datetime.now(timezone.utc).isoformat()}, None)
    return s3, store


def run_aggregate(dynamo: DynamoDBClient, store: HistoryStore, cold_store=None):
    dashboard_store = MagicMock()
    return (
        build_dashboard_data(
            dynamo_client=dynamo,
            dashboard_store=dashboard_store,
            cold_store=cold_store or MagicMock(),
            hot_table_name="hot",
            tracks_table_name="tracks",
            artists_table_name="artists",
            raw_bucket_name=BUCKET,
            dashboard_bucket_name="dash",
            lookback_days=7,
            daily_trend_days=365,
            history_store=store,
        ),
        dashboard_store,
    )


class TestAggregateFromHistory:
    def test_counts_use_pacific_days_and_counting_rule(self):
        from spotify_lifecycle.history.rows import export_row

        today = datetime.now(PACIFIC).replace(hour=12, minute=0, second=0, microsecond=0)
        rows = [
            export_row(export_record(format_ts(today - timedelta(days=2))), "e"),
            export_row(export_record(format_ts(today - timedelta(days=2, minutes=5)), B), "e"),
            export_row(
                export_record(format_ts(today - timedelta(days=2, minutes=9)), B, 5_000), "e"
            ),
            export_row(export_record("2019-03-01T20:00:00Z"), "e"),
        ]
        _, store = history_store_with(rows)
        meta = {
            "name": "Song",
            "artist_ids": ["spotify:artist:x"],
            "artist_names": ["X"],
            "album_name": "Album",
        }
        dynamo, _ = dynamo_with(
            {A: meta, B: meta}, {"spotify:artist:x": {"name": "X", "genres": ["g"]}}
        )
        result, dashboard_store = run_aggregate(dynamo, store)
        assert result.windows["all_time"]["total_play_count"] == 3
        assert result.windows["last_7_days"]["total_play_count"] == 2
        assert result.metadata["date_range_start"].startswith("2019-03-01")
        day = (today - timedelta(days=2)).date().isoformat()
        assert {"date": day, "play_count": 2} in result.daily_plays
        dashboard_store.write_dashboard_data.assert_called_once()
        assert (BUCKET, "history/catalog/tracks.jsonl.gz") in store.s3.objects

    def test_falls_back_to_summaries_without_history(self):
        cold = MagicMock()
        cold.list_daily_summary_dates.return_value = []
        cold.read_daily_summaries.return_value = []
        dynamo, _ = dynamo_with({}, {})
        result, _ = run_aggregate(dynamo, HistoryStore(FakeS3(), BUCKET), cold_store=cold)
        cold.read_daily_summaries.assert_called_once()
        assert result.metadata["total_play_count"] == 0

    def test_export_names_fill_tracks_spotify_cannot_return(self):
        from spotify_lifecycle.history.rows import export_row
        from spotify_lifecycle.history.store import encode_jsonl_gz

        when = format_ts(datetime.now(PACIFIC) - timedelta(days=1))
        s3, store = history_store_with([export_row(export_record(when), "e")])
        s3.put_object(
            Bucket=BUCKET,
            Key="imports/e/names.jsonl.gz",
            Body=encode_jsonl_gz(
                [{"track": A, "name": "Gone Song", "artist": "Old Artist", "album": "Old Album"}]
            ),
        )
        dynamo, _ = dynamo_with({}, {})
        result, _ = run_aggregate(dynamo, store)
        top = result.windows["all_time"]
        assert top["top_tracks"][0]["track_name"] == "Gone Song"
        assert top["top_artists"][0]["artist_name"] == "Old Artist"

    def test_ten_years_fit_the_lambda_budget(self):
        """10 years, 150k plays, 5,000 tracks, 1,200 artists: bounded calls and compute.

        Measured production latency is ~47 ms per S3 GET and ~38 ms per DynamoDB call; with
        these call counts the I/O stays under ~10 s, far inside the 180 s timeout."""
        from spotify_lifecycle.history.rows import export_row

        rng = random.Random(1)
        tracks = [f"spotify:track:{i:022d}" for i in range(5000)]
        artists = [f"spotify:artist:{i:022d}" for i in range(1200)]
        now = datetime.now(timezone.utc)
        rows = []
        for i in range(150_000):
            when = now - timedelta(seconds=rng.uniform(60, 10 * 365 * 86400))
            record = export_record(format_ts(when), rng.choice(tracks))
            record["ts"] = when.strftime("%Y-%m-%dT%H:%M:%SZ") if i % 2 else format_ts(when)
            rows.append(export_row(record, "e"))
        s3, store = history_store_with(rows)
        meta = {
            t: {
                "name": "T",
                "artist_ids": [artists[i % 1200]],
                "artist_names": ["A"],
                "album_name": "Al",
            }
            for i, t in enumerate(tracks)
        }
        dynamo, resource = dynamo_with(meta, {a: {"name": "A", "genres": []} for a in artists})
        s3.calls = {k: 0 for k in s3.calls}

        started = time.monotonic()
        result, _ = run_aggregate(dynamo, store)
        elapsed = time.monotonic() - started

        assert result.metadata["total_play_count"] == sum(map(is_counted, rows))
        assert resource.batch_calls == math.ceil(5000 / 100) + math.ceil(1200 / 100)
        assert s3.calls["get_object"] <= 20
        assert s3.calls["list_objects_v2"] <= 10
        modeled_io = s3.calls["get_object"] * 0.047 + resource.batch_calls * 0.038
        assert modeled_io < 10
        assert elapsed < 60, f"compute took {elapsed:.1f}s"
        assert len(summaries_from_rows(rows)) > 3000


class TestMetadataLoading:
    def test_export_only_track_joins_known_artist(self):
        from spotify_lifecycle.pipeline.aggregate import load_metadata

        dynamo, _ = dynamo_with(
            {A: {"name": "Known", "artist_ids": ["spotify:artist:x"], "artist_names": ["X"]}},
            {"spotify:artist:x": {"name": "X", "genres": ["indie"]}},
        )
        names = {B: {"track": B, "name": "Removed Song", "artist": "x", "album": "Al"}}
        tracks, artists = load_metadata([A, B], dynamo, "tracks", "artists", fallback_names=names)
        assert tracks[B]["artist_ids"] == ["spotify:artist:x"]
        assert not any(k.startswith("export-artist:") for k in artists)

    def test_spotify_lookups_are_capped_per_run(self, monkeypatch):
        from spotify_lifecycle.pipeline import aggregate

        monkeypatch.setattr(aggregate, "MAX_ENRICH_PER_RUN", 100)
        spotify = MagicMock()
        spotify.get_tracks.side_effect = lambda ids: [None] * len(ids)
        dynamo, _ = dynamo_with({}, {})
        ids = [f"spotify:track:{i:022d}" for i in range(300)]
        aggregate.load_metadata(ids, dynamo, "tracks", "artists", spotify_client=spotify)
        assert spotify.get_tracks.call_count == 2


class TestLogCounts:
    """The Lambda runtime prints only the message, so the counts must be in it."""

    def test_metadata_loaded_message_carries_counts(self, caplog):
        from spotify_lifecycle.pipeline.aggregate import load_metadata

        spotify = MagicMock()
        spotify.get_tracks.side_effect = lambda ids: [None] * len(ids)
        dynamo, _ = dynamo_with({A: {"name": "Known", "artist_ids": [], "artist_names": []}}, {})
        names = {B: {"track": B, "name": "Removed", "artist": "Y", "album": "Al"}}
        caplog.set_level("INFO")
        load_metadata([A, B], dynamo, "tracks", "artists", spotify, fallback_names=names)
        messages = [r.getMessage() for r in caplog.records]
        loaded = next(m for m in messages if m.startswith("metadata_loaded "))
        assert "tracks=2 tracks_cached=1 tracks_fetched=0 tracks_export_names=1" in loaded
        assert "tracks_unnamed=0" in loaded
        incomplete = next(m for m in messages if m.startswith("track enrichment incomplete"))
        assert "requested=1 fetched=0 unavailable=1 stopped=no" in incomplete

    def test_merge_message_carries_counts(self, caplog):
        from spotify_lifecycle.history.merge import merge_new_plays

        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        s3 = FakeS3(clock=start)
        store = HistoryStore(s3, BUCKET)
        store.write_state({"watermark": start.isoformat()}, None)
        s3.tick(hours=2)
        s3.put_raw(BUCKET, "dt=2026-12-01/events_x.jsonl", [raw_event("2026-12-01T20:00:00Z")])
        caplog.set_level("INFO")
        merge_new_plays(store)
        message = next(r.getMessage() for r in caplog.records if "history_merge_complete" in r.msg)
        assert message == (
            "history_merge_complete objects_read=1 plays_added=1 years_written=2026 complete=True"
        )
