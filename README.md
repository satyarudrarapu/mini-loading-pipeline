# Mini Loading Pipeline

A four-stage data pipeline that pulls USGS earthquake data into Snowflake.

```
EventBridge Scheduler (15 min)
  → ECS Fargate ingest  → S3 raw/
  → S3 event notification
  → SQS sort queue
  → ECS Fargate sort    → S3 sorted/
  → SQS load queue
  → PySpark local       → Snowflake
```

**changes applied:**
- ECS Fargate for ingest and sort (not Lambda)
- PySpark local mode for load (not EMR — not available on Free Tier)

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Python | 3.12 | Pipeline code |
| Java | 17 (Eclipse Temurin) | PySpark |
| Docker Desktop | Any | Build ECS images |
| AWS CLI | 2.x | Deploy and authenticate |
| Git | Any | Version control |

**Environment variables for every Spark session:**
```powershell
$env:JAVA_HOME             = "C:\Program Files\Eclipse Adoptium\jdk-17.0.21.9-hotspot"
$env:HADOOP_HOME           = "C:\hadoop"
$env:HADOOP_USER_NAME      = "spark"
$env:PYSPARK_PYTHON        = "$PWD\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:Path                  = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"
```

---

## Setup (run once)

```powershell
# 1. Clone and enter the project
git clone https://github.com/<your-username>/USGS.git
cd USGS

# 2. Create virtual environment and install dependencies
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

# 3. Log in to AWS
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" login

# 4. Deploy ingest stage (ECS + EventBridge)
.venv\Scripts\python.exe scripts\deploy.py

# 5. Deploy sort stage (SQS + ECS + S3 notification + DLQ alarm)
.venv\Scripts\python.exe scripts\deploy_sort.py

# 6. Run backfill (downloads historical data to S3)
.venv\Scripts\python.exe scripts\run_backfill.py --start 2026-11-01 --end 2026-11-07
```

---

## AWS login

Run this once per session. Your session expires after 12 hours.

```powershell
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" login
```

A browser opens. Sign in with Google. When the terminal shows **"Updated profile default"**, you are ready.

**Verify it worked:**
```powershell
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sts get-caller-identity
```

You do not need to do anything else. Every script calls `scripts/load_creds.py` automatically, which loads credentials into the process before making any boto3 call. Works in any terminal — VS Code or PowerShell.

---

## Run the tests

```powershell
# All 37 unit tests (no AWS needed for sort rules + Spark schema tests)
.venv\Scripts\python.exe -m pytest tests/ -v

# F1 ingest worker (local)
.venv\Scripts\python.exe scripts\test_ingest.py --worker

# F1 ingest worker (ECS invoke)
.venv\Scripts\python.exe scripts\test_ingest.py --invoke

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
```

---

## Runbook

### How to deploy

```powershell
# Log in first
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" login

# Deploy ingest (ECS + EventBridge)
.venv\Scripts\python.exe scripts\deploy.py

# Deploy sort (SQS + ECS + S3 notification + DLQ alarm)
.venv\Scripts\python.exe scripts\deploy_sort.py
```

Deploy is idempotent — safe to run again if something changes.

---

### How to re-load one date

Use this when a date in Snowflake has wrong data or needs to be refreshed.
The job deletes existing rows for that date before inserting (N1 — idempotent).

```powershell
# Set Spark environment variables first (see Prerequisites above), then:
.venv\Scripts\python.exe scripts\test_load.py --run-spark --data-date 2026-11-01
```

Replace `2026-11-01` with any date that has sorted files in S3.

After the job completes, the load-queue messages for that date are deleted automatically.

---

### How to load all dates from the queue

```powershell
# Set Spark environment variables first, then:
.venv\Scripts\python.exe scripts\test_load.py --run-submitter
```

This drains the SQS load queue, groups messages by `(table, data_date)`,
and runs one Spark job per group. Each group's messages are deleted on success.

---

### How to empty the DLQ

The sort DLQ holds messages that failed sort 5 times in a row (F5).
Check what failed before purging.

**Check what is in the DLQ:**
```powershell
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sqs receive-message `
  --queue-url https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-sort-dlq `
  --max-number-of-messages 10 `
  --query "Messages[].Body" --output text
```

**If the messages are from a known test (e.g. `raw/unknown/x.txt`) or already fixed, purge:**
```powershell
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" sqs purge-queue `
  --queue-url https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-sort-dlq
```

After purging, the CloudWatch DLQ alarm returns to OK state within a few minutes.

---

### How to check for silent data loss (N3)

```powershell
.venv\Scripts\python.exe scripts\reconcile.py
```

Prints any raw S3 objects that have no `sorted=true` tag and no matching DLQ message.
Expected output on a healthy day: `N3 PASS — 0 missing objects.`

---

### How to stop the pipeline (save costs)

```powershell
# Disable EventBridge Scheduler (stops new ingest runs)
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" scheduler update-schedule `
  --name mini-loading-pipeline-ingest-schedule `
  --state DISABLED `
  --schedule-expression "rate(15 minutes)" `
  --flexible-time-window Mode=OFF `
  --target file://C:\Users\savenlaptop-45\AppData\Local\Temp\sched_target.json
```

Or disable in the AWS Console: EventBridge → Schedules → `mini-loading-pipeline-ingest-schedule` → Edit → Disabled.

The sort worker on ECS stops automatically when the queue is empty (Fargate tasks exit when the process exits).

---

### How to restart the pipeline

```powershell
# Enable EventBridge Scheduler
& "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe" scheduler update-schedule `
  --name mini-loading-pipeline-ingest-schedule `
  --state ENABLED `
  --schedule-expression "rate(15 minutes)" `
  --flexible-time-window Mode=OFF `
  --target file://C:\Users\savenlaptop-45\AppData\Local\Temp\sched_target.json
```

Or enable in the AWS Console: EventBridge → Schedules → `mini-loading-pipeline-ingest-schedule` → Edit → Enabled.

---

## AWS resources

All resources are in `ap-southeast-2` (Sydney).

| Resource | Name |
|----------|------|
| S3 bucket | `mini-loading-pipeline-bucket` |
| ECS cluster | `mini-loading-pipeline-cluster` |
| ECS ingest task def | `mini-loading-pipeline-ingest-task` |
| ECS sort task def | `mini-loading-pipeline-sort-task` |
| EventBridge schedule | `mini-loading-pipeline-ingest-schedule` |
| SQS sort queue | `mini-loading-pipeline-sort` |
| SQS sort DLQ | `mini-loading-pipeline-sort-dlq` |
| SQS load queue | `mini-loading-pipeline-load` |
| CloudWatch alarm | `mini-loading-pipeline-sort-dlq-alarm` |
| Secrets Manager | `mini-loading-pipeline/snowflake` |

The Snowflake secret stores key-pair authentication credentials (no password):
```json
{
  "account":     "PNIBBYQ-SUB89791",
  "user":        "SATYARUDRARAPU",
  "private_key": "-----BEGIN PRIVATE KEY-----\n...",
  "database":    "USGS",
  "schema":      "usgs",
  "warehouse":   "COMPUTE_WH",
  "role":        "ACCOUNTADMIN"
}
```

The matching RSA public key is registered on the Snowflake user:
```sql
ALTER USER SATYARUDRARAPU SET RSA_PUBLIC_KEY='<public_key_b64>';
```

---

## Snowflake objects

| Object | Location | Description |
|--------|----------|-------------|
| Database | `USGS` | All earthquake data |
| Schema | `USGS.usgs` | Earthquake schema |
| Table | `USGS.usgs.earthquakes` | All rows, one per feature per file |
| View | `USGS.usgs.earthquakes_latest` | One row per event id (latest `updated`) |

**View the data:**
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

-- Latest 10 earthquakes by magnitude
SELECT id, mag, place, time_utc, status
FROM earthquakes_latest
ORDER BY mag DESC LIMIT 10;
```

---

## Project structure

```
USGS/
├── Dockerfile                        # ECS container image
├── requirements.txt                  # Python dependencies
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
│   ├── load_creds.py                 # AWS credential loader (all scripts)
│   ├── deploy.py                     # Deploy ingest stage
│   ├── deploy_sort.py                # Deploy sort stage
│   ├── run_backfill.py               # Run historical backfill
│   ├── test_ingest.py                # Test ingest (F1, F2)
│   ├── test_sort.py                  # Test sort (F3-F6, N3)
│   ├── test_load.py                  # Test load (F7, F8)
│   ├── reconcile.py                  # No-silent-loss check (N3)
│   └── verify_spark.py               # Spark environment check
├── tests/
│   ├── test_sort_rules.py            # Sort rule unit tests (21 tests)
│   ├── test_spark_job.py             # Spark schema unit tests (16 tests)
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
| F3 | S3 event notification to sort queue | `scripts/deploy_sort.py` |
| F4 | Sort worker: raw/ → sorted/, tag sorted=true | `pipeline/sort/worker.py` |
| F5 | Unmatched files go to DLQ after 5 receives | `pipeline/sort/worker.py` |
| F6 | Sort worker sends table+date to load queue | `pipeline/sort/worker.py` |
| F7 | Load submitter: one job per group, no duplicates | `pipeline/load/submitter.py` |
| F8 | Spark: explicit schema, one row/feature, __metadata__ | `pipeline/load/spark_job.py` |
| F9 | Snowflake view: one row per id, epoch → TIMESTAMP_NTZ | `pipeline/load/snowflake_view.sql` |
| F10 | JSON log: file_ingested, object_sorted, rows_loaded | all three workers |
| N1 | Idempotent: re-run changes nothing | spark_job DELETE before insert |
| N2 | Fail loud: failed messages go to DLQ, alarm fires | `scripts/deploy_sort.py` |
| N3 | No silent loss: reconcile script | `scripts/reconcile.py` |
| N4 | No transform in load: vendor fields as-is | `pipeline/load/spark_job.py` |
| N5 | Config not literals: one settings module | `pipeline/settings.py` |
| N6 | Unit tests: sort rules + Spark parse | `tests/` |
| N7 | UTC everywhere: epoch ms in table, TIMESTAMP_NTZ in view | all stages |
