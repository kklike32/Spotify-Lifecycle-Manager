"""Analyst stage: Builds analytics and aggregates.

This module computes comprehensive analytics from play history and generates
a single dashboard_data.json artifact. All analytics are precomputed to avoid
live queries in the browser (zero query cost).

Design Principles:
- Compute once, read many times (S3 static serving)
- No unbounded queries (explicit limits on Top-N)
- Schema-validated output (Pydantic DashboardData model)
- Idempotent: safe to retry (same input → same output)

Cost Model:
- Compute: 1-2 seconds Lambda execution (nightly)
- Storage: ~100KB JSON file in S3 (negligible)
- Reads: Free via S3 static website or CloudFront
"""

import json
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from spotify_lifecycle.history.merge import merge_new_plays
from spotify_lifecycle.history.rows import is_counted, pacific_date
from spotify_lifecycle.history.store import HistoryStore
from spotify_lifecycle.models import DashboardData
from spotify_lifecycle.pipeline.enrich import enrich_artists_batch, enrich_tracks_batch
from spotify_lifecycle.spotify.client import SpotifyClient
from spotify_lifecycle.storage.dynamo import DynamoDBClient
from spotify_lifecycle.storage.s3 import S3ColdStore, S3DashboardStore
from spotify_lifecycle.utils.logfmt import with_fields

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
logger = logging.getLogger(__name__)


def build_dashboard_data(
    dynamo_client: DynamoDBClient,
    dashboard_store: S3DashboardStore,
    cold_store: S3ColdStore,
    hot_table_name: str,
    tracks_table_name: str,
    artists_table_name: str,
    raw_bucket_name: str,
    dashboard_bucket_name: str,
    lookback_days: int = 90,
    daily_trend_days: int | None = None,
    hourly_lookback_days: int = 7,
    spotify_client: SpotifyClient | None = None,
    history_store: HistoryStore | None = None,
    deadline: float | None = None,
) -> DashboardData:
    """Build precomputed dashboard data with multi-window top lists (cost-optimized).

    With `history_store`, plays come from the canonical history (after merging new pipeline
    plays); without it, or before the first import, from the legacy daily summaries.
    `deadline` is a `time.monotonic()` value after which no Spotify enrichment starts.
    """
    now = datetime.now(PACIFIC_TZ)
    if daily_trend_days is None:
        daily_trend_days = lookback_days

    def _is_summary_plausible(
        summary: dict, max_total_per_day: int = 2000, max_single_track: int = 600
    ) -> bool:
        """Validate a summary is within reasonable bounds to avoid multiplied totals."""
        total = int(summary.get("total_plays", 0))
        counts: dict[str, int] = summary.get("track_counts", {}) or {}
        track_count = len(counts)

        if total < 0:
            logger.warning(
                "summary rejected: negative total",
                extra={"summary_date": summary.get("date"), "total": total},
            )
            return False

        if total > max_total_per_day:
            logger.warning(
                "summary rejected: total exceeds max",
                extra={
                    "summary_date": summary.get("date"),
                    "total": total,
                    "max_total_per_day": max_total_per_day,
                },
            )
            return False

        if track_count == 0 and total > 0:
            logger.warning(
                "summary rejected: total present with zero tracks",
                extra={"summary_date": summary.get("date"), "total": total},
            )
            return False

        # Allow heavy repeat listening of a single track (e.g., 50+ plays).
        if track_count == 1:
            max_track_total = int(next(iter(counts.values()), 0))
            if max_track_total > max_single_track:
                logger.warning(
                    "summary rejected: single-track total exceeds max",
                    extra={
                        "summary_date": summary.get("date"),
                        "total": total,
                        "max_single_track": max_single_track,
                    },
                )
                return False
            return True

        # For multi-track days, flag extreme averages that hint at duplicated merges.
        avg_per_track = total / track_count if track_count else 0
        if avg_per_track > max_single_track:
            logger.warning(
                "summary rejected: average per track exceeds max_single_track",
                extra={
                    "summary_date": summary.get("date"),
                    "average": avg_per_track,
                    "track_count": track_count,
                    "max_single_track": max_single_track,
                },
            )
            return False

        return True

    history = merge_new_plays(history_store) if history_store else None
    if history is not None:
        all_summaries = summaries_from_rows(history.rows)
        summary_start_date = (
            datetime.fromisoformat(all_summaries[0]["date"]).date() if all_summaries else now.date()
        )
    else:
        summary_dates = sorted(cold_store.list_daily_summary_dates(raw_bucket_name))
        summary_start_date = summary_dates[0].date() if summary_dates else now.date()
        # Read all available summaries once (legacy path: one GET per calendar day)
        all_summaries = cold_store.read_daily_summaries(
            raw_bucket_name,
            datetime.combine(summary_start_date, datetime.min.time()).astimezone(timezone.utc),
            datetime.combine(now.date(), datetime.min.time()).astimezone(timezone.utc),
        )
    summary_end_date = now.date()

    validated_summaries: list[dict] = []
    for summary in all_summaries:
        summary_date = summary.get("date")
        if not summary_date:
            logger.warning("summary rejected: missing date", extra={"summary": summary})
            continue
        if _is_summary_plausible(summary):
            validated_summaries.append(summary)
        else:
            logger.error(
                "dropping implausible summary",
                extra={"summary_date": summary_date, "total_plays": summary.get("total_plays")},
            )

    summary_lookup = {
        datetime.fromisoformat(summary["date"]).date(): summary for summary in validated_summaries
    }

    window_specs = {
        "all_time": {"start": summary_start_date, "end": summary_end_date},
        "year_to_date": {
            "start": summary_end_date.replace(month=1, day=1),
            "end": summary_end_date,
        },
        "last_30_days": {"start": summary_end_date - timedelta(days=30), "end": summary_end_date},
        "last_7_days": {"start": summary_end_date - timedelta(days=7), "end": summary_end_date},
    }

    window_counts: dict[str, dict] = {}
    all_track_ids: set[str] = set()

    for key, spec in window_specs.items():
        start_date = spec["start"]
        end_date = spec["end"]
        if start_date > end_date:
            start_date = end_date

        track_counts: dict[str, int] = defaultdict(int)
        total_plays = 0

        for summary in validated_summaries:
            summary_date = datetime.fromisoformat(summary["date"]).date()
            if start_date <= summary_date <= end_date:
                for track_id, count in summary.get("track_counts", {}).items():
                    track_counts[track_id] += int(count)
                total_plays += int(summary.get("total_plays", 0))

        all_track_ids.update(track_counts.keys())
        window_counts[key] = {
            "start": start_date,
            "end": end_date,
            "track_counts": track_counts,
            "total_plays": total_plays,
        }

    track_metadata_cache, artist_metadata_cache = load_metadata(
        sorted(all_track_ids),
        dynamo_client,
        tracks_table_name,
        artists_table_name,
        spotify_client=spotify_client,
        fallback_names=history_store.read_import_names() if history is not None else None,
        deadline=deadline,
    )
    if history is not None:
        write_catalog_snapshot(history_store, track_metadata_cache, artist_metadata_cache)

    def build_window_payload(window_key: str) -> dict:
        data = window_counts[window_key]
        track_counts = data["track_counts"]
        total_plays = data["total_plays"]
        artist_counts: dict[str, int] = defaultdict(int)
        genre_counts: dict[str, int] = defaultdict(int)
        top_tracks: list[dict] = []

        sorted_tracks = sorted(track_counts.items(), key=lambda x: x[1], reverse=True)
        for track_id, count in sorted_tracks:
            metadata = track_metadata_cache.get(track_id) or {}

            # Skip tracks with no metadata (not enriched yet)
            if not metadata or not metadata.get("name"):
                logger.warning(
                    f"Skipping track {track_id} - no metadata in cache",
                    extra={"track_id": track_id, "play_count": count},
                )
                continue

            artist_ids_for_track = metadata.get("artist_ids") or [
                fallback_artist_key(name) for name in metadata.get("artist_names", [])
            ]
            artist_names = []
            for artist_id in artist_ids_for_track:
                artist_meta = artist_metadata_cache.get(artist_id) or {}
                artist_counts[artist_id] += count
                artist_name = artist_meta.get("name", "")
                if artist_name:  # Only add if we have a real name
                    artist_names.append(artist_name)
                for genre in artist_meta.get("genres", []):
                    genre_counts[genre] += count

            # Skip if we don't have artist names (corrupted data)
            if not artist_names:
                logger.warning(
                    f"Skipping track {metadata.get('name')} - no artist names",
                    extra={"track_id": track_id, "track_name": metadata.get("name")},
                )
                continue

            if len(top_tracks) < 50:
                top_tracks.append(
                    {
                        "track_id": track_id,
                        "track_name": metadata.get("name"),
                        "artist_name": ", ".join(artist_names),
                        "album_name": metadata.get("album_name", ""),
                        "play_count": count,
                    }
                )

        top_artists: list[dict] = []
        sorted_artists = sorted(artist_counts.items(), key=lambda x: x[1], reverse=True)[:50]
        for artist_id, play_count in sorted_artists:
            artist_meta = artist_metadata_cache.get(artist_id) or {}
            artist_name = artist_meta.get("name", "")

            # Skip artists with no name (corrupted/missing data)
            if not artist_name:
                logger.warning(
                    f"Skipping artist {artist_id} - no name in cache",
                    extra={"artist_id": artist_id, "play_count": play_count},
                )
                continue

            top_artists.append(
                {
                    "artist_id": artist_id,
                    "artist_name": artist_name,
                    "genres": artist_meta.get("genres", []),
                    "play_count": play_count,
                }
            )

        top_genres_sorted = sorted(genre_counts.items(), key=lambda x: x[1], reverse=True)[:20]
        top_genres = [{"genre": genre, "play_count": count} for genre, count in top_genres_sorted]

        return {
            "label": window_key,
            "start": datetime.combine(data["start"], datetime.min.time(), tzinfo=PACIFIC_TZ),
            "end": datetime.combine(data["end"], datetime.min.time(), tzinfo=PACIFIC_TZ),
            "top_tracks": top_tracks,
            "top_artists": top_artists,
            "top_genres": top_genres,
            "total_play_count": total_plays,
            "unique_track_count": len(track_counts),
            "unique_artist_count": len(artist_counts),
        }

    windows_payload = {key: build_window_payload(key) for key in window_counts.keys()}

    default_window_order = ["last_30_days", "last_7_days", "year_to_date", "all_time"]
    default_window = next((w for w in default_window_order if w in windows_payload), "all_time")
    selected_window = windows_payload.get(default_window, {})

    # Daily plays from summaries (daily_trend_days inclusive)
    trend_start_date = summary_end_date - timedelta(days=daily_trend_days)
    daily_plays: list[dict] = []
    current_date = trend_start_date
    while current_date <= summary_end_date:
        play_count = summary_lookup.get(current_date, {}).get("total_plays", 0)
        daily_plays.append({"date": current_date.isoformat(), "play_count": play_count})
        current_date += timedelta(days=1)

    # Hourly distribution from hot store (bounded by TTL)
    hourly_start_pacific = now - timedelta(days=min(hourly_lookback_days, lookback_days))
    hourly_start_utc = hourly_start_pacific.astimezone(timezone.utc)
    now_utc = now.astimezone(timezone.utc)
    hourly_counts: dict[int, int] = defaultdict(int)
    plays_for_hours = dynamo_client.query_plays_by_date_range(
        hot_table_name, hourly_start_utc.isoformat(), now_utc.isoformat()
    )
    for play in plays_for_hours:
        try:
            played_at = datetime.fromisoformat(play["played_at"]).astimezone(PACIFIC_TZ)
        except (KeyError, ValueError):
            continue
        hourly_counts[played_at.hour] += 1

    hourly_distribution = [
        {"hour": hour, "play_count": hourly_counts.get(hour, 0)} for hour in range(24)
    ]

    all_time_window = windows_payload.get("all_time", {})
    metadata = {
        "generated_at": now.isoformat(),
        "total_play_count": all_time_window.get("total_play_count", 0),
        "unique_track_count": all_time_window.get("unique_track_count", 0),
        "unique_artist_count": all_time_window.get("unique_artist_count", 0),
        "genre_count": len(all_time_window.get("top_genres", [])),
        "date_range_start": datetime.combine(
            summary_start_date, datetime.min.time(), tzinfo=PACIFIC_TZ
        ).isoformat(),
        "date_range_end": datetime.combine(
            summary_end_date, datetime.min.time(), tzinfo=PACIFIC_TZ
        ).isoformat(),
        "default_window": default_window,
    }
    previous_total_play_count = sum(
        int(summary.get("total_plays", 0))
        for summary in validated_summaries
        if datetime.fromisoformat(summary["date"]).date() < summary_end_date
    )
    aggregate_daily_new_plays = metadata["total_play_count"] - previous_total_play_count
    aggregate_summary_days_processed = len(validated_summaries)

    # Emit CloudWatch Embedded Metric Format (EMF) for metric extraction
    metric_event = {
        "_aws": {
            "Timestamp": int(now.timestamp() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": "spotify-lifecycle",
                    "Dimensions": [[]],
                    "Metrics": [
                        {"Name": "aggregate_total_play_count", "Unit": "None"},
                        {"Name": "aggregate_unique_tracks", "Unit": "None"},
                        {"Name": "aggregate_daily_new_plays", "Unit": "Count"},
                        {"Name": "aggregate_summary_days_processed", "Unit": "Count"},
                        {"Name": "daily_trend_days", "Unit": "Count"},
                        {"Name": "daily_plays_points", "Unit": "Count"},
                    ],
                }
            ],
        },
        "event": "aggregate_completed",
        "aggregate_total_play_count": metadata["total_play_count"],
        "aggregate_unique_tracks": metadata["unique_track_count"],
        "aggregate_daily_new_plays": aggregate_daily_new_plays,
        "aggregate_summary_days_processed": aggregate_summary_days_processed,
        "daily_trend_days": daily_trend_days,
        "daily_plays_points": len(daily_plays),
        "unique_artist_count": metadata["unique_artist_count"],
        "summary_days": aggregate_summary_days_processed,
        "summary_start_date": summary_start_date.isoformat(),
        "summary_end_date": summary_end_date.isoformat(),
        "date_range_start": metadata["date_range_start"],
        "date_range_end": metadata["date_range_end"],
    }
    print(json.dumps(metric_event))  # EMF format for auto metric creation
    logger.info(
        "aggregate_completed",
        extra={
            "total_play_count": metadata["total_play_count"],
            "unique_track_count": metadata["unique_track_count"],
        },
    )

    dashboard_data = DashboardData(
        generated_at=now,
        time_range={
            "start": datetime.combine(summary_start_date, datetime.min.time(), tzinfo=PACIFIC_TZ),
            "end": datetime.combine(summary_end_date, datetime.min.time(), tzinfo=PACIFIC_TZ),
        },
        metadata=metadata,
        top_tracks=selected_window.get("top_tracks", []),
        top_artists=selected_window.get("top_artists", []),
        daily_plays=daily_plays,
        hourly_distribution=hourly_distribution,
        top_genres=selected_window.get("top_genres", []),
        windows=windows_payload,
    )

    dashboard_store.write_dashboard_data(
        dashboard_bucket_name, dashboard_data.model_dump(mode="json")
    )

    return dashboard_data


# -----------------------------------------------------------------------------
# History-mode helpers
# -----------------------------------------------------------------------------

FALLBACK_ARTIST_PREFIX = "export-artist:"
# Spotify lookups per run and kind (50 per request). The rest wait for the next run or for
# scripts/preload_metadata.py; this keeps a rate-limited run well inside the Lambda timeout.
MAX_ENRICH_PER_RUN = 500


def fallback_artist_key(name: str) -> str:
    """Key for an artist known only by name (from export fallback names)."""
    return f"{FALLBACK_ARTIST_PREFIX}{name}"


def summaries_from_rows(rows: list[dict]) -> list[dict]:
    """Daily summaries (Pacific days) of counted plays, in the legacy summary shape."""
    per_day: dict = defaultdict(lambda: defaultdict(int))
    for row in rows:
        if is_counted(row):
            per_day[pacific_date(row["ts"])][row["track"]] += 1
    return [
        {
            "date": day.isoformat(),
            "total_plays": sum(counts.values()),
            "track_counts": dict(counts),
        }
        for day, counts in sorted(per_day.items())
    ]


def _plain(value):
    """DynamoDB items carry Decimal; make them JSON-friendly."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_plain(v) for v in value]
    return value


def load_metadata(
    track_ids: list[str],
    dynamo_client: DynamoDBClient,
    tracks_table: str,
    artists_table: str,
    spotify_client: SpotifyClient | None = None,
    fallback_names: dict[str, dict] | None = None,
    deadline: float | None = None,
) -> tuple[dict[str, dict], dict[str, dict]]:
    """Track and artist metadata: cache first (batched), then Spotify for what is missing,
    then export names for tracks Spotify cannot return. Cached artists are never overwritten,
    so genres stored before the Personal tier stay intact."""
    tracks = {
        k: _plain(v)
        for k, v in dynamo_client.batch_get_items(tracks_table, "track_id", track_ids).items()
    }
    missing = [t for t in track_ids if not tracks.get(t, {}).get("name")]
    fetched_tracks: dict[str, dict] = {}
    if missing and spotify_client:
        fetched_tracks = enrich_tracks_batch(
            missing[:MAX_ENRICH_PER_RUN], spotify_client, dynamo_client, tracks_table, deadline
        )
        tracks.update(fetched_tracks)

    artist_ids = sorted(
        {
            a
            for meta in tracks.values()
            for a in meta.get("artist_ids") or []
            if a.startswith("spotify:artist:") and not a.endswith(":unknown")
        }
    )
    artists = {
        k: _plain(v)
        for k, v in dynamo_client.batch_get_items(artists_table, "artist_id", artist_ids).items()
    }
    missing_artists = [a for a in artist_ids if not artists.get(a, {}).get("name")]
    fetched_artists: dict[str, dict] = {}
    if missing_artists and spotify_client:
        fetched_artists = enrich_artists_batch(
            missing_artists[:MAX_ENRICH_PER_RUN],
            spotify_client,
            dynamo_client,
            artists_table,
            deadline,
        )
        artists.update(fetched_artists)

    # An export-only track by an artist we already know joins that artist, not a duplicate.
    artist_by_name = {
        meta["name"].casefold(): artist_id
        for artist_id, meta in sorted(artists.items(), reverse=True)
        if meta.get("name") and artist_id.startswith("spotify:artist:")
    }
    fallback_used = 0
    for track_id in track_ids:
        if tracks.get(track_id, {}).get("name") or not fallback_names:
            continue
        names = fallback_names.get(track_id)
        if not names or not names.get("name"):
            continue
        artist = names.get("artist") or ""
        known_id = artist_by_name.get(artist.casefold()) if artist else None
        tracks[track_id] = {
            "name": names["name"],
            "artist_ids": [known_id] if known_id else [],
            "artist_names": [artist] if artist else [],
            "album_name": names.get("album") or "",
            "fallback": True,
        }
        if artist and not known_id:
            artists.setdefault(fallback_artist_key(artist), {"name": artist, "genres": []})
        fallback_used += 1

    fields = {
        "tracks": len(track_ids),
        "tracks_cached": len(track_ids) - len(missing),
        "tracks_fetched": len(fetched_tracks),
        "tracks_export_names": fallback_used,
        "tracks_unnamed": sum(1 for t in track_ids if not tracks.get(t, {}).get("name")),
        "artists": len(artist_ids),
        "artists_cached": len(artist_ids) - len(missing_artists),
        "artists_fetched": len(fetched_artists),
        "artists_missing": sum(1 for a in artist_ids if not artists.get(a, {}).get("name")),
    }
    logger.info(with_fields("metadata_loaded", fields), extra=fields)
    return tracks, artists


def write_catalog_snapshot(
    store: HistoryStore, tracks: dict[str, dict], artists: dict[str, dict]
) -> None:
    """Write the metadata used for this run next to the history, for later queries.

    The snapshot is never read back by the pipeline; a failure is logged, not raised."""
    track_rows = [
        {
            "track": track_id,
            "name": meta.get("name"),
            "artist_ids": meta.get("artist_ids") or [],
            "artist_names": meta.get("artist_names") or [],
            "album_id": meta.get("album_id"),
            "album_name": meta.get("album_name"),
            "duration_ms": meta.get("duration_ms"),
            "release_date": meta.get("release_date"),
        }
        for track_id, meta in sorted(tracks.items())
        if meta.get("name") and not meta.get("fallback")
    ]
    artist_rows = [
        {"artist": artist_id, "name": meta.get("name"), "genres": meta.get("genres") or []}
        for artist_id, meta in sorted(artists.items())
        if meta.get("name") and artist_id.startswith("spotify:artist:")
    ]
    try:
        store.write_catalog("tracks", track_rows)
        store.write_catalog("artists", artist_rows)
    except Exception as e:  # noqa: BLE001 - snapshot is optional
        logger.warning("catalog snapshot not written", extra={"error": type(e).__name__})
