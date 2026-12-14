# Mini Loading Pipeline

A four-stage data pipeline that pulls USGS earthquake data into Snowflake.

```
EventBridge Scheduler (15 min)
  → ECS Fargate ingest  → S3 raw/
  → S3 event notification
  → SQS sort queue      → SQS sort DLQ
  → ECS Fargate sort    → S3 sorted/
  → SQS load queue      → SQS load DLQ
  → PySpark local       → Snowflake
```

**Senior's changes applied:**
- ECS Fargate for ingest and sort (not Lambda)
- PySpark local mode for load (not EMR — not available on Free Tier)
- Terraform 1.17.3 for all infrastructure (destroy-ready for Milestone 6)
- Load DLQ added alongside sort DLQ

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Python | 3.14 | Pipeline code |
| Java | 25 (Eclipse Temurin) | PySpark JVM |
| Docker Desktop | Any | Build ECS images |
| AWS CLI | 2.x | Deploy and authenticate |
| Terraform | 1.17.3 | Infrastructure as code |
| Git | Any | Version control |

**Hadoop winutils (Windows only):**
```
C:\hadoop\bin\winutils.exe
C:\hadoop\bin\hadoop.dll
```
Download from: https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.5/bin

---

## Setup (run once)

```powershell
# 1. Clone and enter the project
git clone https://github.com/satyarudrarapu/mini-loading-pipeline.git
cd USGS

# 2. Create virtual environment and install dependencies
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

# 3. Log in to AWS
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" login

# 4. Deploy all infrastructure with Terraform
. scripts\tf_env.ps1        # loads credentials + moves to terraform/
terraform init
terraform apply

# 5. Run backfill (downloads historical data to S3)
cd ..
.venv\Scripts\python.exe scripts\run_backfill.py --start 2026-11-01 --end 2026-11-07
```

---

## AWS session and Terraform setup

Run this once per terminal session. Sessions expire after 12 hours.

```powershell
# From the project root — loads credentials AND moves into terraform/
. scripts\tf_env.ps1
```

Then run any Terraform command:
```powershell
terraform plan
terraform apply
# terraform destroy   ← only after demo, when senior says go
```

---

## Run the tests

```powershell
# All 38 unit tests (no AWS needed)
.venv\Scripts\python.exe -m pytest tests/ -v

# F1 ingest worker (local)
.venv\Scripts\python.exe scripts\test_ingest.py --worker

# F2 backfill + N1 idempotency
.venv\Scripts\python.exe scripts\run_backfill.py --start 2026-11-01 --end 2026-11-07

# F3 F4 F5 F6 sort pipeline (run --run-worker in a second terminal first)
.venv\Scripts\python.exe scripts\test_sort.py --run-worker     # terminal 1
.venv\Scripts\python.exe scripts\test_sort.py --test-f3-f6     # terminal 2
.venv\Scripts\python.exe scripts\test_sort.py --test-f5

# N3 no silent loss
.venv\Scripts\python.exe scripts\test_sort.py --test-n3

# F7 load submitter grouping + dedup
.venv\Scripts\python.exe scripts\test_load.py --test-f7

# F8 Spark load (one date)
.venv\Scripts\python.exe scripts\test_load.py --run-spark --data-date 2026-11-01

# N2 load DLQ routing (sends corrupt message, verifies it reaches load DLQ and alarm fires)
.venv\Scripts\python.exe scripts\test_load.py --test-load-dlq
```

---

## Runbook

### How to deploy

```powershell
# Log in first
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" login

# Load credentials and move to terraform folder
. scripts\tf_env.ps1

# Deploy / update all infrastructure
terraform apply
```

---

### How to re-load one date

The job deletes existing rows for that date before inserting (N1 — idempotent).

```powershell
.venv\Scripts\python.exe scripts\test_load.py --run-spark --data-date 2026-11-01
```

---

### How to load all dates from the queue

```powershell
.venv\Scripts\python.exe scripts\test_load.py --run-submitter
```

---

### How to test the load DLQ (N2)

Sends a corrupt message to the load queue, receives it 6 times so SQS
exhausts `maxReceiveCount=5` and moves it to the load DLQ, then confirms
the DLQ has the message and the CloudWatch alarm fired.

```powershell
.venv\Scripts\python.exe scripts\test_load.py --test-load-dlq
```

Expected output:
```
[4] Confirming message arrived in load DLQ...
  PASS: load DLQ has 1 message(s) — corrupt message rerouted correctly
[5] Checking CloudWatch alarm state...
  PASS: alarm is in ALARM state
[6] Purging load DLQ...
  Load DLQ purged. Alarm will return to OK within a few minutes.
=== LOAD DLQ TEST PASSED ===
```

---

### How to empty the sort DLQ

The sort DLQ holds messages that failed sort 5 times in a row (F5).
Check what failed before purging.

```powershell
# Check what is in the sort DLQ
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sqs receive-message `
  --queue-url https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-sort-dlq `
  --max-number-of-messages 10 `
  --query "Messages[].Body" --output text

# Purge if messages are from known tests or already fixed
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sqs purge-queue `
  --queue-url https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-sort-dlq
```

### How to empty the load DLQ

```powershell
# Check what is in the load DLQ
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sqs receive-message `
  --queue-url https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-load-dlq `
  --max-number-of-messages 10 `
  --query "Messages[].Body" --output text

# Purge if the Spark failure is fixed
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sqs purge-queue `
  --queue-url https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-load-dlq
```

---

### How to check for silent data loss (N3)

```powershell
.venv\Scripts\python.exe scripts\reconcile.py
```

Expected output on a healthy day: `N3 PASSED: no silent loss detected.`

---

### How to stop the pipeline (save costs)

Disable EventBridge Scheduler in the AWS Console:
EventBridge → Schedules → `mini-loading-pipeline-ingest-schedule` → Edit → Disabled.

---

## AWS resources

All resources are in `ap-southeast-2` (Sydney).
All resources are managed by Terraform (`terraform/`).

| Resource | Name |
|----------|------|
| S3 bucket | `mini-loading-pipeline-bucket` |
| ECR repo | `mini-loading-pipeline-ingest` |
| ECS cluster | `mini-loading-pipeline-cluster` |
| ECS ingest task def | `mini-loading-pipeline-ingest-task` |
| ECS sort task def | `mini-loading-pipeline-sort-task` |
| EventBridge schedule | `mini-loading-pipeline-ingest-schedule` |
| SQS sort queue | `mini-loading-pipeline-sort` |
| SQS sort DLQ | `mini-loading-pipeline-sort-dlq` |
| SQS load queue | `mini-loading-pipeline-load` |
| SQS load DLQ | `mini-loading-pipeline-load-dlq` |
| CW alarm (sort) | `mini-loading-pipeline-sort-dlq-alarm` |
| CW alarm (load) | `mini-loading-pipeline-load-dlq-alarm` |
| Secrets Manager | `mini-loading-pipeline/snowflake` |

---

## Snowflake objects

| Object | Location | Description |
|--------|----------|-------------|
| Database | `USGS` | All earthquake data |
| Schema | `USGS.usgs` | Earthquake schema |
| Table | `USGS.usgs.earthquakes` | All rows, one per feature per file |
| View | `USGS.usgs.earthquakes_latest` | One row per event id (latest `updated`) |

```sql
USE DATABASE USGS;
USE SCHEMA usgs;

-- Row counts by date (F8)
SELECT data_date, COUNT(*) AS rows
FROM earthquakes
GROUP BY data_date ORDER BY data_date;

-- Latest view check (F9): both counts must be equal
SELECT COUNT(*) AS total, COUNT(DISTINCT id) AS distinct_ids
FROM earthquakes_latest;

-- Top 10 earthquakes by magnitude
SELECT id, mag, place, time_utc, status
FROM earthquakes_latest
ORDER BY mag DESC LIMIT 10;
```

---

## Project structure

```
USGS/
├── Dockerfile                        # ECS container image (python:3.14-slim)
├── requirements.txt                  # Python 3.14 dependencies
├── pipeline/
│   ├── settings.py                   # All config in one place (N5)
│   ├── ingest/
│   │   ├── worker.py                 # ECS ingest worker (F1)
│   │   └── backfill.py               # Historical backfill (F2)
│   ├── sort/
│   │   ├── rules.py                  # Pydantic sort rules (F4)
│   │   └── worker.py                 # ECS sort worker (F4)
│   └── load/
│       ├── spark_job.py              # PySpark load job (F8)
│       ├── submitter.py              # Load queue submitter (F7)
│       └── snowflake_view.sql        # View DDL (F9)
├── scripts/
│   ├── load_creds.py                 # AWS credential loader
│   ├── deploy.py                     # Deploy ingest stage (Python fallback)
│   ├── deploy_sort.py                # Deploy sort stage (Python fallback)
│   ├── run_backfill.py               # Run historical backfill
│   ├── test_ingest.py                # Test ingest (F1, F2)
│   ├── test_sort.py                  # Test sort (F3-F6, N3)
│   ├── test_load.py                  # Test load (F7, F8, N2 load DLQ)
│   ├── reconcile.py                  # No-silent-loss check (N3)
│   └── tf_env.ps1                    # Terraform + AWS session setup
├── terraform/                        # All infrastructure as code
│   ├── main.tf                       # Provider config
│   ├── variables.tf                  # Config values
│   ├── s3.tf                         # S3 bucket + notification
│   ├── sqs.tf                        # Sort + load queues + DLQs
│   ├── ecr.tf                        # ECR repository
│   ├── ecs.tf                        # ECS cluster + task definitions
│   ├── iam.tf                        # IAM roles + policies
│   ├── eventbridge.tf                # EventBridge schedule
│   ├── cloudwatch.tf                 # DLQ alarms (N2)
│   └── outputs.tf                    # Queue URLs + ARNs
├── tests/
│   ├── test_sort_rules.py            # Sort rule unit tests (21 tests)
│   ├── test_spark_job.py             # Spark schema unit tests (17 tests)
│   └── fixtures/
│       └── sample.geojson            # 3-feature test fixture
└── docs/
    └── milestone-documentation.md   # Full setup guide
```

---

## Requirements traceability

| ID | Requirement | File |
|----|-------------|------|
| F1 | Ingest every 15 min to S3 raw/ | `pipeline/ingest/worker.py` |
| F2 | Backfill historical data | `pipeline/ingest/backfill.py` |
| F3 | S3 event notification to sort queue | `terraform/s3.tf` |
| F4 | Sort worker: raw/ → sorted/, tag sorted=true | `pipeline/sort/worker.py` |
| F5 | Unmatched files go to sort DLQ after 5 receives | `terraform/sqs.tf` |
| F6 | Sort worker sends table+date to load queue | `pipeline/sort/worker.py` |
| F7 | Load submitter: one job per group, no duplicates | `pipeline/load/submitter.py` |
| F8 | Spark: explicit schema, one row/feature, __metadata__ | `pipeline/load/spark_job.py` |
| F9 | Snowflake view: one row per id, epoch → TIMESTAMP_NTZ | `pipeline/load/snowflake_view.sql` |
| F10 | JSON log: file_ingested, object_sorted, rows_loaded | all three workers |
| N1 | Idempotent: re-run changes nothing | `spark_job.py` DELETE before insert |
| N2 | Fail loud: DLQ alarms fire on failure; submitter returns unparseable messages immediately so they reach DLQ | `terraform/cloudwatch.tf`, `pipeline/load/submitter.py` |
| N3 | No silent loss: reconcile script | `scripts/reconcile.py` |
| N4 | No transform in load: vendor fields as-is | `pipeline/load/spark_job.py` |
| N5 | Config not literals: one settings module | `pipeline/settings.py` |
| N6 | Unit tests: sort rules + Spark parse | `tests/` (38 tests) |
| N7 | UTC everywhere: epoch ms in table, TIMESTAMP_NTZ in view | all stages |
