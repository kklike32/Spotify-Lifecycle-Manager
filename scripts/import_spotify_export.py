#!/usr/bin/env python3
"""Import a Spotify Extended Streaming History export into the canonical history in S3.

Dry run by default: it reads, reconciles, checks invariants and prints what would change.

    # Dry run from a local copy of the raw bucket (no AWS access needed)
    uv run python -I scripts/import_spotify_export.py \\
        --export-dir "<export folder>" --raw-dir tmp/raw-events --offline

    # Dry run against S3 (lists the bucket; reads raw objects from --raw-dir when unchanged)
    AWS_PROFILE=spotify-lifecycle uv run python -I scripts/import_spotify_export.py \\
        --export-dir "<export folder>" --raw-dir tmp/raw-events --bucket <raw bucket>

    # Write (same command plus --write)

The export folder is read as data only. Fields that identify your network, device or private
sessions are dropped before anything is stored. See src/spotify_lifecycle/history/.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import boto3

from spotify_lifecycle.history.importer import (
    apply_plan,
    build_plan,
    describe,
    load_export,
    read_local_raw,
    read_local_summaries,
    read_s3_raw,
)
from spotify_lifecycle.history.store import HistoryStore


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--export-dir", type=Path, required=True)
    parser.add_argument("--raw-dir", type=Path, help="local copy of the raw bucket")
    parser.add_argument("--bucket", help="raw events bucket (required unless --offline)")
    parser.add_argument("--offline", action="store_true", help="dry run from --raw-dir only")
    parser.add_argument("--write", action="store_true", help="write to S3 (default: dry run)")
    parser.add_argument("--manifest-out", type=Path, help="also save the manifest as JSON")
    parser.add_argument("--region", default="us-east-1")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    if args.offline and args.write:
        parser.error("--offline is a dry run; drop it to write")
    if not args.offline and not args.bucket:
        parser.error("--bucket is required unless --offline")
    if args.offline and not args.raw_dir:
        parser.error("--offline needs --raw-dir")

    export = load_export(args.export_dir)
    store = None
    if args.offline:
        events, raw_objects, watermark = read_local_raw(args.raw_dir)
        legacy = read_local_summaries(args.raw_dir)
    else:
        store = HistoryStore(boto3.client("s3", region_name=args.region), args.bucket)
        events, raw_objects, watermark = read_s3_raw(store, args.raw_dir)
        legacy = read_local_summaries(args.raw_dir) if args.raw_dir else None

    plan = build_plan(export, events, raw_objects, watermark, store, legacy)
    for line in describe(plan.manifest):
        print(line)
    if args.manifest_out:
        args.manifest_out.write_text(json.dumps(plan.manifest, indent=2, sort_keys=True))
        print(f"Manifest saved to {args.manifest_out}")

    if not args.write:
        print("\nDry run: nothing was written. Add --write to apply.")
        return 0
    manifest = apply_plan(plan, store)
    print("\nWritten:")
    for key in manifest["written"]:
        print(f"  s3://{args.bucket}/{key}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
