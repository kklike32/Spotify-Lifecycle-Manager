# -----------------------------------------------------------------------------
# Read-only role for coding agents
# -----------------------------------------------------------------------------
# Agents run with this role; changes are applied by a person with their own
# identity. It can inspect the deployment and run `terraform plan -lock=false`,
# but cannot write, read secret values, or read user data.

locals {
  agent_account_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}"
}

resource "aws_iam_role" "agent_readonly" {
  name        = "${var.project_name}-agent-readonly"
  description = "Read-only access for coding agents"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "${local.agent_account_arn}:root" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    Name = "${var.project_name}-agent-readonly"
  }
}

resource "aws_iam_role_policy_attachment" "agent_view_only" {
  role       = aws_iam_role.agent_readonly.name
  policy_arn = "arn:aws:iam::aws:policy/job-function/ViewOnlyAccess"
}

resource "aws_iam_role_policy" "agent_readonly" {
  name = "${var.project_name}-agent-inspect"
  role = aws_iam_role.agent_readonly.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "LogsMetricsAndCost"
        Effect = "Allow"
        Action = [
          "logs:Describe*", "logs:FilterLogEvents", "logs:GetLogEvents",
          "logs:StartQuery", "logs:StopQuery", "logs:GetQueryResults",
          "logs:ListTagsForResource", "logs:ListTagsLogGroup",
          "cloudwatch:Describe*", "cloudwatch:GetMetricData",
          "cloudwatch:GetMetricStatistics", "cloudwatch:ListMetrics",
          "cloudwatch:ListTagsForResource",
          "budgets:ViewBudget", "budgets:ListTagsForResource",
          "ce:GetCostAndUsage", "ce:ListCostAllocationTags",
        ]
        Resource = "*"
      },
      {
        Sid    = "ResourceConfigurationForPlan"
        Effect = "Allow"
        Action = [
          "s3:GetBucket*", "s3:GetAccelerateConfiguration", "s3:GetEncryptionConfiguration",
          "s3:GetLifecycleConfiguration", "s3:GetReplicationConfiguration",
          "s3:ListBucket",
          "dynamodb:Describe*", "dynamodb:ListTagsOfResource",
          "lambda:GetFunction*", "lambda:GetPolicy", "lambda:ListTags",
          "lambda:ListVersionsByFunction",
          "events:Describe*", "events:List*",
          "sns:Get*", "sns:List*",
          "iam:Get*", "iam:List*",
          "cloudfront:Get*", "cloudfront:List*",
          "ssm:DescribeParameters", "ssm:ListTagsForResource",
        ]
        Resource = "*"
      },
      {
        Sid    = "StateAndDashboardObjects"
        Effect = "Allow"
        Action = "s3:GetObject"
        Resource = [
          "arn:aws:s3:::spotify-lifecycle-terraform-state-kk/prod/terraform.tfstate",
          "${aws_s3_bucket.dashboard.arn}/*",
        ]
      },
      {
        Sid    = "NeverSecretsOrUserData"
        Effect = "Deny"
        Action = [
          "ssm:GetParameter*", "secretsmanager:GetSecretValue",
          "dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query", "dynamodb:Scan",
          "sts:AssumeRole",
        ]
        Resource = "*"
      },
      {
        Sid      = "NeverRawEvents"
        Effect   = "Deny"
        Action   = "s3:GetObject"
        Resource = "${aws_s3_bucket.raw_events.arn}/*"
      },
    ]
  })
}
