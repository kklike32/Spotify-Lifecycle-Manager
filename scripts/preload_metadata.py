#!/usr/bin/env python3
"""Pre-load track and artist metadata for every track in your history.

The aggregate enriches at most what fits in its time budget, so run this once after importing an
export. It reads the cache in batches, asks Spotify only for what is missing (50 IDs per
request, paced), and writes with cache-once semantics, so a cached artist keeps its genres.
Re-running continues where it stopped. On QUOTA_EXCEEDED it stops; run it again later.

Dry run by default (reads the cache, calls nothing at Spotify):

    AWS_PROFILE=spotify-lifecycle uv run python -I scripts/preload_metadata.py \\
        --export-dir "<export folder>" --raw-dir tmp/raw-events

Fetch and write: add --write. Spotify credentials come from .env, as for run_ingest.py.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

from spotify_lifecycle.history.importer import load_export
from spotify_lifecycle.history.rows import TRACK_PREFIX
from spotify_lifecycle.pipeline.enrich import (
    SPOTIFY_BATCH_SIZE,
    artist_metadata_from_raw,
    fetch_in_batches,
    track_metadata_from_raw,
)

logger = logging.getLogger("preload_metadata")


def collect_track_uris(export_dir: Path | None, raw_dir: Path | None) -> list[str]:
    uris: set[str] = set()
    if export_dir:
        uris.update(row["track"] for row in load_export(export_dir).rows)
    if raw_dir:
        for path in raw_dir.glob("dt=*/*.jsonl"):
            for line in path.read_text().splitlines():
                if line.strip():
                    uris.add(json.loads(line)["track_id"])
    return sorted(u for u in uris if u.startswith(TRACK_PREFIX))


def missing_keys(dynamo, table: str, key_name: str, keys: list[str]) -> list[str]:
    cached = dynamo.batch_get_items(table, key_name, keys)
    return [k for k in keys if not (cached.get(k) or {}).get("name")]


def preload(
    dynamo,
    spotify,
    uris: list[str],
    kind: str,
    table: str,
    pause_seconds: float,
    limit: int | None,
) -> dict:
    """Fetch and cache missing items of one kind ("track" or "artist")."""
    fetch = spotify.get_tracks if kind == "track" else spotify.get_artists
    parse = track_metadata_from_raw if kind == "track" else artist_metadata_from_raw
    write = dynamo.write_track_metadata if kind == "track" else dynamo.write_artist_metadata
    todo = uris[:limit] if limit else uris
    written = unavailable = 0
    stopped = None
    for start in range(0, len(todo), SPOTIFY_BATCH_SIZE):
        chunk = todo[start : start + SPOTIFY_BATCH_SIZE]
        models, gone, stopped = fetch_in_batches(chunk, fetch, parse, pause_seconds=0)
        for model in models.values():
            written += bool(write(table, model))
        unavailable += len(gone)
        print(f"  {kind}s: {min(start + len(chunk), len(todo))}/{len(todo)} requested")
        if stopped:
            break
        if start + SPOTIFY_BATCH_SIZE < len(todo):
            time.sleep(pause_seconds)
    return {
        "requested": len(todo),
        "written": written,
        "unavailable": unavailable,
        "stopped": stopped,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--export-dir", type=Path)
    parser.add_argument("--raw-dir", type=Path, help="local copy of the raw bucket")
    parser.add_argument("--write", action="store_true", help="call Spotify and write the cache")
    parser.add_argument("--pause", type=float, default=1.0, help="seconds between requests")
    parser.add_argument("--limit", type=int, help="at most this many tracks this run")
    args = parser.parse_args(argv)
    if not args.export_dir and not args.raw_dir:
        parser.error("give --export-dir and/or --raw-dir")
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")

    from spotify_lifecycle.config import load_config
    from spotify_lifecycle.storage.dynamo import DynamoDBClient

    config = load_config()
    storage = config.storage
    dynamo = DynamoDBClient(region_name=storage.region)

    uris = collect_track_uris(args.export_dir, args.raw_dir)
    missing_tracks = missing_keys(dynamo, storage.tracks_table_name, "track_id", uris)
    print(f"Tracks: {len(uris)} in history, {len(missing_tracks)} not cached")

    if not args.write:
        requests = -(-len(missing_tracks) // SPOTIFY_BATCH_SIZE)
        print(f"Dry run: about {requests} track requests plus artist requests. Add --write.")
        return 0

    from spotify_lifecycle.spotify.client import SpotifyClient

    spotify = SpotifyClient(
        client_id=config.spotify.client_id, client_secret=config.spotify.client_secret
    )
    spotify.authenticate(refresh_token=config.spotify.refresh_token)

    result = preload(
        dynamo, spotify, missing_tracks, "track", storage.tracks_table_name, args.pause, args.limit
    )
    print(f"Tracks: {result}")
    if result["stopped"]:
        print("Stopped early (Spotify quota). Run again later; cached items are skipped.")
        return 1

    tracks = dynamo.batch_get_items(storage.tracks_table_name, "track_id", uris)
    artist_ids = sorted(
        {
            a
            for t in tracks.values()
            for a in t.get("artist_ids") or []
            if a.startswith("spotify:artist:") and not a.endswith(":unknown")
        }
    )
    missing_artists = missing_keys(dynamo, storage.artists_table_name, "artist_id", artist_ids)
    print(f"Artists: {len(artist_ids)} referenced, {len(missing_artists)} not cached")
    result = preload(
        dynamo, spotify, missing_artists, "artist", storage.artists_table_name, args.pause, None
    )
    print(f"Artists: {result}")
    return 1 if result["stopped"] else 0


if __name__ == "__main__":
    sys.exit(main())
