# Spotify Lifecycle Manager

Serverless pipeline for Spotify listening analytics. It ingests play history, deduplicates events
and serves a static dashboard that needs no database queries.

[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)

- Dashboard: <https://duxm8wxkfwvhm.cloudfront.net>
- Repo: <https://github.com/kklike32/Spotify-Lifecycle-Manager>

## Architecture

```mermaid
flowchart LR
  Spotify[Spotify API] --> Ingest[Ingest Lambda]
  Ingest --> Hot[DynamoDB hot store]
  Ingest --> Cold[S3 raw events and daily summaries]
  Hot --> Enrich[Enrich Lambda]
  Enrich --> Meta[DynamoDB metadata]
  Cold --> Backfill[Backfill Lambda]
  Backfill --> Cold
  Cold --> Aggregate[Aggregate Lambda]
  Aggregate <--> History[S3 play history]
  Meta --> Aggregate
  Aggregate --> Dash[S3 dashboard_data.json]
  Dash --> CDN[CloudFront] --> Browser[Dashboard]
```

| Job | Schedule (UTC) | Does |
| --- | --- | --- |
| ingest | hourly | Reads recent plays using a cursor |
| enrich | hourly, at :05 | Caches track and artist metadata |
| backfill | daily, 01:50 | Rebuilds missing daily summaries |
| aggregate | daily, 08:01 | Merges new plays into the play history, then writes `dashboard_data.json` |
| playlist | Monday 08:00, **disabled by default** | Builds a weekly playlist |

Built with Python, Spotipy, AWS (Lambda, EventBridge, DynamoDB, S3, CloudFront, CloudWatch),
Terraform and a static HTML/CSS/JS dashboard.

## Setup

### Prerequisites

- A Spotify developer app (client ID and secret)
- An AWS account
- AWS CLI 2.32+, Terraform 1.10+, Python 3.11+ and [`uv`](https://docs.astral.sh/uv/)

```bash
uv sync --extra dev
cp .env.example .env   # local scripts only; never commit it
```

`.env.example` lists the variables. The required ones are `SPOTIFY_CLIENT_ID`,
`SPOTIFY_CLIENT_SECRET` and `SPOTIFY_REFRESH_TOKEN`.

### AWS access

Use temporary credentials, not access keys.

```bash
# Once per machine: a profile that Terraform can read
aws configure set profile.spotify-lifecycle.credential_process \
  "aws configure export-credentials --profile default --format process"
aws configure set profile.spotify-lifecycle.region us-east-1

# Each session (lasts up to 12 hours)
aws login
export AWS_PROFILE=spotify-lifecycle
```

Terraform also creates a read-only role, `spotify-lifecycle-agent-readonly`, for coding agents. To
use it, add a profile that assumes it:

```bash
aws configure set profile.spotify-agent.role_arn \
  "arn:aws:iam::<account-id>:role/spotify-lifecycle-agent-readonly"
aws configure set profile.spotify-agent.source_profile spotify-lifecycle
aws configure set profile.spotify-agent.region us-east-1
```

### Spotify refresh token

```bash
uv run python scripts/generate_spotify_refresh_token.py
```

Spotify refresh tokens expire after six months. When Spotify returns `invalid_grant`, do not retry:
generate a new token and replace it in `.env` and in SSM Parameter Store.

## Deploy

Follow [`infra/terraform/README.md`](infra/terraform/README.md) for the first deployment. It covers
the state bucket, bucket names and SSM secrets you need to set for your own account.

After that:

```bash
./scripts/deploy.sh lambda      # build the package, then terraform apply
./scripts/deploy.sh dashboard   # build and upload the dashboard
```

`deploy.sh` with `lambda`, `terraform` or `all` applies Terraform **without asking first**. To
review changes, run `terraform plan` yourself.

## Development

```bash
make test        # tests use fake AWS credentials; no sign-in needed
make lint
make check       # format, lint and test
```

To preview the dashboard locally, see [`dashboard/site/README.md`](dashboard/site/README.md).
Operational scripts are described in [`scripts/README.md`](scripts/README.md).

## Play history

Spotify's API returns only your last 50 plays and leaves out most skipped plays, so the pipeline
alone cannot hold a lifetime of listening. The play history fills that in from your
[Extended Streaming History](https://www.spotify.com/account/privacy/) export.

- **Layout:** one gzip JSON Lines file per Pacific calendar year in the raw bucket,
  `history/plays/year=YYYY/plays.jsonl.gz`, plus `history/state.json`. Each row is one play,
  marked `src: export` or `src: pipeline`; export rows the pipeline also saw carry its
  `pipeline_id`. Imports are archived under `imports/<export_id>/`.
- **Counting:** a play counts when it lasted 30 seconds or more (pipeline plays have no duration
  and always count), unless it is a double entry of another play. Plays from private sessions
  count. Days are Pacific days.
- **Daily merge:** the aggregate adds raw events written since the last run, checks that no play
  was lost, and rewrites only the years that changed. Before the first import it reads the daily
  summaries instead.
- **Logs:** each aggregate run logs `history_merge_complete` (plays added, years rewritten) and
  `metadata_loaded` (tracks and artists cached, fetched from Spotify, named from the export, or
  still unnamed) with the counts in the message.
- **Import:** `scripts/import_spotify_export.py` (dry run by default), then
  `scripts/preload_metadata.py`. See [scripts/README.md](scripts/README.md).

## Data and privacy

- **Stored:** play history, track and artist metadata, and derived aggregates. From an export,
  only the track, timestamps, duration, and skip, shuffle, offline and start/end reasons are
  kept. IP address, platform, country, user agent and the private-session flag are dropped.
- **Not stored:** audio, passwords, or Spotify credentials in code.
- **Secrets:** Lambdas read Spotify credentials from SSM Parameter Store.
- **Retention:** listening history in S3 is kept forever. The raw bucket is versioned, so an
  overwritten history file can be restored for 90 days. The DynamoDB hot store holds only the
  last 7 days.
- **Public:** the dashboard and its data file are readable by anyone with the URL.

## Costs

Designed to stay under about $1 a month for one listener. CloudWatch alarms are the part to watch:
10 alarm metrics are free and this project uses 9.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Empty or old dashboard | Did the aggregate Lambda run and write to S3? |
| Missing history | Ingest logs, and the cursor in the state table |
| `invalid_grant` | Replace the refresh token |
| Spotify 429 | Lower the ingest frequency |

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md). Security reports: [`SECURITY.md`](SECURITY.md).

## License

MIT, see [`LICENSE`](LICENSE). Made by Keenan Kalra.
