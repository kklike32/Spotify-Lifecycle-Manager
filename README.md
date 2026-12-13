# Spotify Lifecycle Manager

Serverless pipeline for Spotify listening analytics that ingests play history, deduplicates events, and serves a zero-query dashboard.

[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)

## Live Demo

- Repo: <https://github.com/kklike32/Spotify-Lifecycle-Manager>
- Dashboard: <https://duxm8wxkfwvhm.cloudfront.net>

## Features

- Cursor-based ingestion to avoid gaps in play history
- Idempotent processing and dedupe keys
- Hot store (DynamoDB) + cold store (S3) retention strategy
- Precomputed, static dashboard JSON for zero-query reads
- Optional weekly playlist automation is available for manual use, but its schedule is disabled by default

## Tech Stack

- Python 3.11+, Spotipy
- AWS Lambda, EventBridge, DynamoDB, S3, CloudWatch
- Terraform (infra)
- Static dashboard (HTML/CSS/JS)

## Architecture

```mermaid
flowchart LR
  Spotify[Spotify API] --> Ingest[Ingest Lambda]
  Ingest --> Hot[DynamoDB Hot Store]
  Ingest --> Cold[S3 Cold Store]
  Hot --> Enrich[Enrich Lambda]
  Enrich --> Meta[DynamoDB Metadata]
  Meta --> Aggregate[Aggregate Lambda]
  Aggregate --> Dash[S3 dashboard_data.json]
  Dash --> Browser["Dashboard (Browser)"]
```

## Setup

### Prerequisites

- Spotify Developer App (Client ID + Client Secret)
- AWS account with credentials configured locally
- Terraform 1.0+
- Python 3.11+ (recommended: `uv`)

### Environment Variables

Copy `.env.example` to `.env` for local scripts only (never commit `.env`).

| Variable | Required | Purpose |
| --- | --- | --- |
| `SPOTIFY_CLIENT_ID` | Yes | Spotify app client ID |
| `SPOTIFY_CLIENT_SECRET` | Yes | Spotify app client secret |
| `SPOTIFY_REFRESH_TOKEN` | Yes | OAuth refresh token for non-interactive runs |
| `SPOTIFY_REDIRECT_URI` | No | OAuth redirect URI for refresh-token generation |
| `SOURCE_PLAYLIST_ID` | No | Seed playlist ID for manual weekly playlist generation |
| `LOOKBACK_DAYS` | No | Recent-play lookback window (default 7) |
| `AGGREGATION_FREQUENCY_DAYS` | No | Aggregate window (default 7) |
| `USER_ID` | No | Spotify user ID (`me` supported) |
| `AWS_REGION` | No | AWS region (default `us-east-1`) |
| `HOT_TABLE_NAME` | No | DynamoDB hot table name |
| `TRACKS_TABLE_NAME` | No | DynamoDB tracks table name |
| `ARTISTS_TABLE_NAME` | No | DynamoDB artists table name |
| `STATE_TABLE_NAME` | No | DynamoDB state table name |
| `RAW_BUCKET_NAME` | No | S3 raw data bucket |
| `DASHBOARD_BUCKET_NAME` | No | S3 dashboard bucket |
| `ENVIRONMENT` | No | Environment label (e.g., `development`) |
| `DASHBOARD_DATA_URL` | No | Dashboard JSON URL for local UI testing |

### AWS access

Use temporary credentials, not access keys. This needs AWS CLI 2.32 or later.

```bash
# Once per machine: a profile that Terraform and SDKs can read
aws configure set profile.spotify-lifecycle.credential_process \
  "aws configure export-credentials --profile default --format process"
aws configure set profile.spotify-lifecycle.region us-east-1

# Each session (lasts up to 12 hours)
aws login
```

Set `AWS_PROFILE=spotify-lifecycle` in `.env`, or export it before running Terraform.
Tests use fake credentials and need no sign-in.

### Spotify OAuth (refresh token)

Spotify refresh tokens for user-authorized apps expire after six months. When Spotify
returns `invalid_grant`, the stored refresh token is expired or revoked: do not retry it.
Generate a new token, then replace `SPOTIFY_REFRESH_TOKEN` locally or in AWS SSM Parameter
Store for production use.

```bash
uv run python scripts/generate_spotify_refresh_token.py
```

The helper reads `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET`, and optional
`SPOTIFY_REDIRECT_URI` from `.env`; `--client-id`, `--client-secret`, and `--redirect-uri`
can override those values.

## Deploy

### Terraform

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars
# edit terraform.tfvars with your values
terraform init
terraform apply
```

### Store Secrets in SSM

```bash
aws ssm put-parameter \
  --name "/spotify-lifecycle/spotify/client_id" \
  --value "YOUR_CLIENT_ID" \
  --type "SecureString"

aws ssm put-parameter \
  --name "/spotify-lifecycle/spotify/client_secret" \
  --value "YOUR_CLIENT_SECRET" \
  --type "SecureString"

aws ssm put-parameter \
  --name "/spotify-lifecycle/spotify/refresh_token" \
  --value "YOUR_REFRESH_TOKEN" \
  --type "SecureString"
```

To replace an expired refresh token, rerun the same command with `--overwrite`.

### Deploy App Components

```bash
./scripts/deploy.sh all
# or
./scripts/deploy.sh lambda
./scripts/deploy.sh dashboard
```

## Local Development

```bash
uv venv
uv sync
uv run pytest -q
```

Dashboard (static):

```bash
# Serve dashboard locally (simple option)
python -m http.server --directory dashboard/site 8000
```

## Data & Privacy

- Stored: track/artist metadata, play history events, and derived aggregates
- Not stored: audio content, user passwords, or Spotify credentials in code
- Tokens: refresh token should live in SSM Parameter Store for production
- Retention: hot store uses TTL (default 7 days); cold store persists until deleted
- Deletion: remove your S3 objects and DynamoDB tables to purge data

## Costs

Designed to be near-zero cost for personal use when using infrequent schedules and low data volumes. Costs rise with higher ingest frequency, long-term S3 retention, and CloudWatch logs.

## Troubleshooting

- CORS errors: confirm CloudFront/S3 CORS settings and dashboard URL
- Spotify 429: lower ingest frequency or add backoff
- Missing history: verify cursor state and lookback window
- Empty dashboard: confirm aggregate Lambda writes to S3

## Roadmap

- OAuth bootstrap CLI
- Multi-user support
- Optional Athena queries for ad-hoc analysis

## Contributing

See `CONTRIBUTING.md` for setup, tests, and PR guidelines.

## License

MIT — see `LICENSE`.

Made by Keenan Kalra
