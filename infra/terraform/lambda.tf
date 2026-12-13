# -----------------------------------------------------------------------------
# Lambda Deployment Package (shared across all functions)
# -----------------------------------------------------------------------------

# Use pre-built Lambda package with dependencies
# Run: ./build_lambda_package.sh before terraform apply
locals {
  lambda_package_path = "${path.module}/.terraform/lambda_package.zip"
}

# -----------------------------------------------------------------------------
# Lambda Function: Ingest
# -----------------------------------------------------------------------------

resource "aws_lambda_function" "ingest" {
  function_name = "${var.project_name}-ingest"
  role          = aws_iam_role.lambda_execution.arn
  handler       = "spotify_lifecycle.lambda_handler.ingest_handler"
  runtime       = var.lambda_runtime
  timeout       = var.ingest_lambda_timeout
  memory_size   = var.ingest_lambda_memory

  filename         = local.lambda_package_path
  source_code_hash = filebase64sha256(local.lambda_package_path)

  environment {
    variables = {
      ENVIRONMENT           = var.environment
      HOT_TABLE_NAME        = aws_dynamodb_table.play_events.name
      TRACKS_TABLE_NAME     = aws_dynamodb_table.tracks.name
      ARTISTS_TABLE_NAME    = aws_dynamodb_table.artists.name
      STATE_TABLE_NAME      = aws_dynamodb_table.state.name
      RAW_BUCKET_NAME       = aws_s3_bucket.raw_events.id
      DASHBOARD_BUCKET_NAME = aws_s3_bucket.dashboard.id
      LOOKBACK_DAYS         = var.lookback_days
      SOURCE_PLAYLIST_ID    = var.source_playlist_id
      USER_ID               = var.user_id
      # Secrets loaded from SSM Parameter Store at runtime
      SPOTIFY_CLIENT_ID_PARAM     = "/${var.project_name}/spotify/client_id"
      SPOTIFY_CLIENT_SECRET_PARAM = "/${var.project_name}/spotify/client_secret"
      SPOTIFY_REFRESH_TOKEN_PARAM = "/${var.project_name}/spotify/refresh_token"
    }
  }

  tags = {
    Name        = "${var.project_name}-ingest"
    Description = "Fetch recent plays from Spotify API"
  }
}

resource "aws_cloudwatch_log_group" "ingest" {
  name              = "/aws/lambda/${aws_lambda_function.ingest.function_name}"
  retention_in_days = var.log_retention_days

  tags = {
    Name        = "${var.project_name}-ingest-logs"
    Description = "Logs for ingestion Lambda with ${var.log_retention_days}-day retention"
  }
}

# -----------------------------------------------------------------------------
# Lambda Function: Enrich
# -----------------------------------------------------------------------------

resource "aws_lambda_function" "enrich" {
  function_name = "${var.project_name}-enrich"
  role          = aws_iam_role.lambda_execution.arn
  handler       = "spotify_lifecycle.lambda_handler.enrich_handler"
  runtime       = var.lambda_runtime
  timeout       = var.enrich_lambda_timeout
  memory_size   = var.enrich_lambda_memory

  filename         = local.lambda_package_path
  source_code_hash = filebase64sha256(local.lambda_package_path)

  environment {
    variables = {
      ENVIRONMENT                 = var.environment
      HOT_TABLE_NAME              = aws_dynamodb_table.play_events.name
      TRACKS_TABLE_NAME           = aws_dynamodb_table.tracks.name
      ARTISTS_TABLE_NAME          = aws_dynamodb_table.artists.name
      STATE_TABLE_NAME            = aws_dynamodb_table.state.name
      RAW_BUCKET_NAME             = aws_s3_bucket.raw_events.id
      DASHBOARD_BUCKET_NAME       = aws_s3_bucket.dashboard.id
      LOOKBACK_DAYS               = var.lookback_days
      DAILY_TREND_DAYS            = var.daily_trend_days
      SOURCE_PLAYLIST_ID          = var.source_playlist_id
      USER_ID                     = var.user_id
      SPOTIFY_CLIENT_ID_PARAM     = "/${var.project_name}/spotify/client_id"
      SPOTIFY_CLIENT_SECRET_PARAM = "/${var.project_name}/spotify/client_secret"
      SPOTIFY_REFRESH_TOKEN_PARAM = "/${var.project_name}/spotify/refresh_token"
    }
  }

  tags = {
    Name        = "${var.project_name}-enrich"
    Description = "Enrich track and artist metadata"
  }
}

resource "aws_cloudwatch_log_group" "enrich" {
  name              = "/aws/lambda/${aws_lambda_function.enrich.function_name}"
  retention_in_days = var.log_retention_days

  tags = {
    Name        = "${var.project_name}-enrich-logs"
    Description = "Logs for enrichment Lambda with ${var.log_retention_days}-day retention"
  }
}

# -----------------------------------------------------------------------------
# Lambda Function: Weekly Playlist
# -----------------------------------------------------------------------------

resource "aws_lambda_function" "playlist" {
  function_name = "${var.project_name}-playlist"
  role          = aws_iam_role.lambda_execution.arn
  handler       = "spotify_lifecycle.lambda_handler.playlist_handler"
  runtime       = var.lambda_runtime
  timeout       = var.playlist_lambda_timeout
  memory_size   = var.playlist_lambda_memory

  filename         = local.lambda_package_path
  source_code_hash = filebase64sha256(local.lambda_package_path)

  environment {
    variables = {
      ENVIRONMENT                 = var.environment
      HOT_TABLE_NAME              = aws_dynamodb_table.play_events.name
      TRACKS_TABLE_NAME           = aws_dynamodb_table.tracks.name
      ARTISTS_TABLE_NAME          = aws_dynamodb_table.artists.name
      STATE_TABLE_NAME            = aws_dynamodb_table.state.name
      RAW_BUCKET_NAME             = aws_s3_bucket.raw_events.id
      DASHBOARD_BUCKET_NAME       = aws_s3_bucket.dashboard.id
      LOOKBACK_DAYS               = var.lookback_days
      DAILY_TREND_DAYS            = var.daily_trend_days
      SOURCE_PLAYLIST_ID          = var.source_playlist_id
      USER_ID                     = var.user_id
      SPOTIFY_CLIENT_ID_PARAM     = "/${var.project_name}/spotify/client_id"
      SPOTIFY_CLIENT_SECRET_PARAM = "/${var.project_name}/spotify/client_secret"
      SPOTIFY_REFRESH_TOKEN_PARAM = "/${var.project_name}/spotify/refresh_token"
    }
  }

  tags = {
    Name        = "${var.project_name}-playlist"
    Description = "Create weekly playlists from unheard tracks"
  }
}

resource "aws_cloudwatch_log_group" "playlist" {
  name              = "/aws/lambda/${aws_lambda_function.playlist.function_name}"
  retention_in_days = var.log_retention_days

  tags = {
    Name        = "${var.project_name}-playlist-logs"
    Description = "Logs for playlist Lambda with ${var.log_retention_days}-day retention"
  }
}

# -----------------------------------------------------------------------------
# Lambda Function: Aggregate
# -----------------------------------------------------------------------------

resource "aws_lambda_function" "aggregate" {
  function_name = "${var.project_name}-aggregate"
  role          = aws_iam_role.lambda_execution.arn
  handler       = "spotify_lifecycle.lambda_handler.aggregate_handler"
  runtime       = var.lambda_runtime
  timeout       = 180                         # 3 minutes (down from 300s)
  memory_size   = var.aggregate_lambda_memory # holds the whole play history in memory

  filename         = local.lambda_package_path
  source_code_hash = filebase64sha256(local.lambda_package_path)

  environment {
    variables = {
      ENVIRONMENT                 = var.environment
      HOT_TABLE_NAME              = aws_dynamodb_table.play_events.name
      TRACKS_TABLE_NAME           = aws_dynamodb_table.tracks.name
      ARTISTS_TABLE_NAME          = aws_dynamodb_table.artists.name
      STATE_TABLE_NAME            = aws_dynamodb_table.state.name
      RAW_BUCKET_NAME             = aws_s3_bucket.raw_events.id
      DASHBOARD_BUCKET_NAME       = aws_s3_bucket.dashboard.id
      LOOKBACK_DAYS               = var.lookback_days
      DAILY_TREND_DAYS            = var.daily_trend_days
      SOURCE_PLAYLIST_ID          = var.source_playlist_id
      USER_ID                     = var.user_id
      SPOTIFY_CLIENT_ID_PARAM     = "/${var.project_name}/spotify/client_id"
      SPOTIFY_CLIENT_SECRET_PARAM = "/${var.project_name}/spotify/client_secret"
      SPOTIFY_REFRESH_TOKEN_PARAM = "/${var.project_name}/spotify/refresh_token"
    }
  }

  tags = {
    Name        = "${var.project_name}-aggregate"
    Description = "Precompute dashboard analytics"
  }
}

resource "aws_cloudwatch_log_group" "aggregate" {
  name              = "/aws/lambda/${aws_lambda_function.aggregate.function_name}"
  retention_in_days = var.log_retention_days

  tags = {
    Name        = "${var.project_name}-aggregate-logs"
    Description = "Logs for aggregation Lambda with ${var.log_retention_days}-day retention"
  }
}

# -----------------------------------------------------------------------------
# Backfill Lambda Function
# -----------------------------------------------------------------------------

resource "aws_lambda_function" "backfill" {
  function_name = "${var.project_name}-backfill"
  role          = aws_iam_role.lambda_execution.arn
  handler       = "spotify_lifecycle.lambda_handler.backfill_handler"
  runtime       = var.lambda_runtime
  timeout       = 120 # 2 minutes
  memory_size   = 256

  filename         = local.lambda_package_path
  source_code_hash = filebase64sha256(local.lambda_package_path)

  environment {
    variables = {
      ENVIRONMENT     = var.environment
      RAW_BUCKET_NAME = aws_s3_bucket.raw_events.id
      BACKFILL_DAYS   = "7" # Check last 7 days for missing summaries
    }
  }

  tags = {
    Name        = "${var.project_name}-backfill"
    Description = "Automated summary backfill for missing data"
  }
}

resource "aws_cloudwatch_log_group" "backfill" {
  name              = "/aws/lambda/${aws_lambda_function.backfill.function_name}"
  retention_in_days = var.log_retention_days

  tags = {
    Name        = "${var.project_name}-backfill-logs"
    Description = "Logs for backfill Lambda with ${var.log_retention_days}-day retention"
  }
}
