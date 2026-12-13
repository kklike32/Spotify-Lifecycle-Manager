# Scripts

Run these from the repo root with `uv run python scripts/<name>.py` (add `--help` for options).
Those that reach AWS use your current credentials; see [AWS access](../README.md#aws-access).

## Inspect (read-only)

| Script | Does | Useful options |
| --- | --- | --- |
| `check_dashboard_health.py` | Checks dashboard freshness, gaps and odd counts | `--days 30`, `--verbose` |
| `stream_logs.py <function>` | Shows Lambda logs; function is `ingest`, `enrich`, `aggregate`, `backfill`, `playlist` or `all` | `--since 1h`, `--follow`, `--filter ERROR` |
| `track_costs.py` | Stores Cost Explorer data in SQLite and reports it | `--update`, `--report` |
| `explain_terraform_plan.py` | Summarizes a Terraform plan in plain English | `--run-plan`, `--plan-file` |

`track_costs.py --update` calls the Cost Explorer API, which AWS charges per request.

## Build and local runs

| Script | Does |
| --- | --- |
| `build_dashboard.py` | Builds hashed assets into `dashboard/site/dist/` |
| `run_ingest.py` | Runs ingestion locally; `--dry-run` available |
| `generate_spotify_refresh_token.py` | Runs the Spotify OAuth flow to get a new refresh token |
| `validate_tf_tags.sh` | Checks Terraform tag values |

## Change data or infrastructure

Run these deliberately, with an admin profile.

| Script | Does | Before you run it |
| --- | --- | --- |
| `backfill_missing_summaries.py` | Rebuilds daily summaries from raw events | Start with `--dry-run`; `--force` overwrites existing ones |
| `recover_daily_summaries.py` | Rewrites daily summaries from the hot store | No dry run. The hot store keeps 7 days, so the oldest day may be partly expired and get a lower total |
| `clean_corrupted_cache.sh` | Deletes track cache entries with no artist names | Deletes without asking |
| `deploy.sh [all\|lambda\|terraform\|dashboard]` | Builds and deploys | Applies Terraform without asking |

## Git hook

`./scripts/hooks/install-hooks.sh` installs a pre-commit hook that runs `make check`. Note that
`make check` reformats files with Black.
