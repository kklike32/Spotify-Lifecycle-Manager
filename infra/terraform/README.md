# Terraform infrastructure

Deploys the whole pipeline to one AWS account.

| Area | Resources |
| --- | --- |
| Storage | 4 DynamoDB tables; S3 buckets for raw events and the dashboard |
| Compute | 5 Lambdas (ingest, enrich, aggregate, backfill, playlist) and their EventBridge rules |
| Delivery | CloudFront in front of a private dashboard bucket |
| Monitoring | Log groups (7-day retention), CloudWatch alarms, SNS email, AWS Budget |
| Access | Lambda execution role; read-only role for coding agents |

See [AWS access](../../README.md#aws-access) for signing in.

## First deployment

1. **State bucket.** `main.tf` stores state in `spotify-lifecycle-terraform-state-kk`. Create your
   own versioned, encrypted bucket and change that name in `main.tf` and `agent_role.tf`.
2. **Variables.**

   ```bash
   cp terraform.tfvars.example terraform.tfvars
   ```

   Set `raw_bucket_name` and `dashboard_bucket_name` to names of your own; S3 names are global and
   the defaults are taken. Set `budget_notification_email` to receive alarm and budget email.
3. **Build, plan, apply.** The Lambda package must exist before Terraform can plan.

   ```bash
   ./build_lambda_package.sh
   terraform init
   terraform plan -out=tfplan
   terraform apply tfplan
   ```

4. **Secrets.** Store them in SSM, not in `terraform.tfvars`:

   ```bash
   for name in client_id client_secret refresh_token; do
     printf '%s: ' "$name"; read -rs value; echo
     aws ssm put-parameter --name "/spotify-lifecycle/spotify/$name" \
       --type SecureString --value "$value"
   done
   ```

   To replace a value later, add `--overwrite`.
5. **Confirm the SNS email.** Alarms are not delivered until you click the link.
6. **Activate the `Project` cost allocation tag** under Billing > Cost allocation tags. The budget
   filters on it and reads $0 until it is active.
7. **Upload the dashboard** from the repo root: `./scripts/deploy.sh dashboard`.

The dashboard URL is `https://$(terraform output -raw cloudfront_domain_name)`.

## Changing things

```bash
terraform fmt
terraform validate
terraform plan -out=tfplan
terraform apply tfplan
```

`./deploy.sh` in this folder builds, plans and asks before applying. `../../scripts/deploy.sh`
applies without asking.

## Raw bucket

The raw bucket holds raw events (`dt=` prefixes, append-only), daily summaries and the play
history (`history/`, rewritten by the aggregate). Versioning is on so a bad history write can be
undone; previous versions expire after 90 days. Only `dt=` objects move to Standard-IA (90 days)
and Glacier Instant Retrieval (365 days); the history is read daily and stays in Standard.
Current objects never expire. To turn versioning off, set it to `Suspended`: S3 cannot return a
bucket to `Disabled`.

## Alarms

| Alarm (`spotify-lifecycle-` prefix) | Means | Look for |
| --- | --- | --- |
| `<function>-errors` | The handler caught an error | `lambda_failed` in that function's logs |
| `lambda-crashes` | A Lambda crashed or timed out | `AWS/Lambda` `Errors` by function |
| `ingest-summary-mismatch` | A daily play count decreased | `count DECREASED` in ingest logs |
| `ingest-summary-write-failed` | A daily summary was not written | `daily_summary_write_failed` |
| `aggregate-summary-rejected` | Aggregate dropped a summary | `summary rejected` in aggregate logs |

```bash
python scripts/stream_logs.py <function> --since 3h   # from the repo root
```

Treat the three summary alarms as data quality incidents. `ingest-summary-mismatch` normally shows
"insufficient data", because it only receives data when something goes wrong.

**Keep alarms within the free tier.** CloudWatch bills per metric an alarm reads, and 10 are free.
These use 9. Each handler logs `lambda_failed` once per failed run and runs at most hourly, so the
error alarms must fire on 1. The optional `aggregate_alarm_mode = "anomaly"` adds 3 metrics, about
$0.30 a month.

## Read-only agent role

`agent_role.tf` creates `spotify-lifecycle-agent-readonly`. It can inspect resources, logs, metrics
and costs, and run `terraform plan -lock=false`. It cannot write, read SSM parameter values or table
items, or read raw events.

## Destroying

`terraform destroy` deletes the tables and, if empty, the buckets. Run `terraform plan -destroy`
first and export any data you want to keep.
