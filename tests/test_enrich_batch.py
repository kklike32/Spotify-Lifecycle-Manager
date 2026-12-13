"""Tests for batch enrichment and the metadata preload script (Spotify mocked)."""

import importlib.util
import time
from pathlib import Path
from unittest.mock import MagicMock

from spotify_lifecycle.pipeline.enrich import (
    artist_metadata_from_raw,
    enrich_artists_batch,
    fetch_in_batches,
    track_metadata_from_raw,
)


class QuotaError(Exception):
    http_status = 429
    msg = "QUOTA_EXCEEDED"


def raw_track(i: int) -> dict:
    return {
        "name": f"Track {i}",
        "artists": [{"id": f"artist{i}", "name": f"Artist {i}"}],
        "album": {"id": f"album{i}", "name": f"Album {i}", "release_date": "2020"},
        "duration_ms": 180_000,
    }


def uris(n: int) -> list[str]:
    return [f"spotify:track:{i:022d}" for i in range(n)]


def test_batches_of_fifty_and_unavailable_items():
    fetch = MagicMock(
        side_effect=lambda ids: [None if i.endswith("7") else raw_track(0) for i in ids]
    )
    found, gone, stopped = fetch_in_batches(uris(120), fetch, track_metadata_from_raw)
    assert [len(c.args[0]) for c in fetch.call_args_list] == [50, 50, 20]
    assert len(gone) == 12 and len(found) == 108 and stopped is None
    assert found[uris(1)[0]].popularity == 0  # Personal tier: no popularity


def test_quota_exceeded_stops_without_retry():
    fetch = MagicMock(side_effect=[[raw_track(0)] * 50, QuotaError()])
    found, _, stopped = fetch_in_batches(uris(150), fetch, track_metadata_from_raw)
    assert stopped == "quota_exceeded" and len(found) == 50 and fetch.call_count == 2


def test_deadline_stops_before_next_request():
    fetch = MagicMock(return_value=[raw_track(0)] * 50)
    _, _, stopped = fetch_in_batches(uris(100), fetch, track_metadata_from_raw, time.monotonic())
    assert stopped == "deadline" and fetch.call_count == 0


def test_artist_without_personal_tier_fields():
    artist = artist_metadata_from_raw("spotify:artist:x", {"name": "X"})
    assert artist.genres == [] and artist.popularity == 0 and artist.followers == 0


def test_artist_batch_uses_cache_once_writes():
    spotify = MagicMock()
    spotify.get_artists.return_value = [{"name": "X", "genres": ["indie"]}]
    dynamo = MagicMock()
    out = enrich_artists_batch(["spotify:artist:x"], spotify, dynamo, "artists")
    dynamo.write_artist_metadata.assert_called_once()
    assert out["spotify:artist:x"]["genres"] == ["indie"]


def load_preload_script():
    path = Path(__file__).parent.parent / "scripts" / "preload_metadata.py"
    spec = importlib.util.spec_from_file_location("preload_metadata", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_preload_writes_and_stops_on_quota(monkeypatch):
    preload = load_preload_script()
    monkeypatch.setattr(preload.time, "sleep", lambda s: None)
    spotify = MagicMock()
    spotify.get_tracks.side_effect = [[raw_track(i) for i in range(50)], QuotaError()]
    dynamo = MagicMock()
    dynamo.write_track_metadata.return_value = True
    result = preload.preload(dynamo, spotify, uris(200), "track", "tracks", 1.0, None)
    assert result == {
        "requested": 200,
        "written": 50,
        "unavailable": 0,
        "stopped": "quota_exceeded",
    }


def test_preload_missing_keys_skips_cached():
    preload = load_preload_script()
    dynamo = MagicMock()
    dynamo.batch_get_items.return_value = {"a": {"name": "A"}, "b": {}}
    assert preload.missing_keys(dynamo, "t", "track_id", ["a", "b", "c"]) == ["b", "c"]
