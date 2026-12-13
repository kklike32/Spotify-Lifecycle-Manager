"""Static checks for Terraform defaults."""

import re
from pathlib import Path


def test_weekly_playlist_schedule_is_disabled_by_default():
    """Weekly playlist creation should not run unless explicitly re-enabled."""
    variables = Path("infra/terraform/variables.tf").read_text()
    eventbridge = Path("infra/terraform/eventbridge.tf").read_text()

    assert 'variable "enable_playlist_schedule"' in variables
    assert "default     = false" in variables
    assert re.search(
        r'state\s*=\s*var\.enable_playlist_schedule \? "ENABLED" : "DISABLED"',
        eventbridge,
    )


def test_budget_start_date_is_static():
    """Budget start date should not drift on every Terraform plan."""
    budget = Path("infra/terraform/budget.tf").read_text()
    variables = Path("infra/terraform/variables.tf").read_text()

    assert "timestamp()" not in budget
    assert "time_period_start = var.budget_time_period_start" in budget
    assert 'variable "budget_time_period_start"' in variables


def test_error_alarms_page_on_a_single_failure():
    """A handler logs lambda_failed once per run, so a higher threshold never fires."""
    alarms = Path("infra/terraform/alarms.tf").read_text()

    for name in ("ingest", "enrich", "playlist", "aggregate", "backfill"):
        block = alarms.split(f'"aws_cloudwatch_metric_alarm" "{name}_errors"')[1]
        block = block.split("\nresource ")[0]
        assert f"{name}_lambda_failed" in block
        assert re.search(r"threshold\s*=\s*1\b", block)
        assert '"GreaterThanOrEqualToThreshold"' in block


def test_budget_tag_filter_uses_user_prefix():
    """Without the user: prefix the budget matches no spend and never alerts."""
    budget = Path("infra/terraform/budget.tf").read_text()

    assert '"user:Project$SpotifyLifecycleManager"' in budget


def test_listening_history_is_never_expired():
    """The raw bucket holds the only long-term copy of the play history."""
    s3 = Path("infra/terraform/s3.tf").read_text()
    lifecycle = s3.split('"aws_s3_bucket_lifecycle_configuration" "raw_events"')[1]
    lifecycle = lifecycle.split("\nresource ")[0]

    assert not re.search(r"\bexpiration\s*\{", lifecycle)
