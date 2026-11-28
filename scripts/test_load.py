"""
Tests for the load stage (F7, F8, N1).
Run from the project root (USGS/):
    .venv/Scripts/python.exe scripts/test_load.py --test-f7
    .venv/Scripts/python.exe scripts/test_load.py --run-spark --table usgs.earthquakes --data-date 2026-11-12
    .venv/Scripts/python.exe scripts/test_load.py --run-submitter
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.load_creds import load, load_config
load()
load_config()

import boto3
from pipeline import settings


def _client(svc: str):
    return boto3.Session(region_name=settings.AWS_REGION).client(svc)


# --test-f7

def test_f7() -> None:
    """
    Test the load submitter logic (F7) without running Spark.
    Verifies:Messages can be read from the load queue,
    Messages are grouped correctly by (table, data_date),
    A second run for the same group is skipped (F7: no duplicate jobs)
    """
    print("=== F7 TEST (load submitter grouping) ===\n")

    from unittest.mock import MagicMock, patch
    from pipeline.load.submitter import _group_messages

    # Build fake messages
    fake_messages = [
        {
            "Body": json.dumps({"table": "usgs.earthquakes", "data_date": "2026-11-12"}),
            "ReceiptHandle": "rh-1",
        },
        {
            "Body": json.dumps({"table": "usgs.earthquakes", "data_date": "2026-11-12"}),
            "ReceiptHandle": "rh-2",
        },
        {
            "Body": json.dumps({"table": "usgs.earthquakes", "data_date": "2026-11-13"}),
            "ReceiptHandle": "rh-3",
        },
    ]

    groups = _group_messages(fake_messages)

    print("[1] Verifying message grouping...")
    assert len(groups) == 2, f"Expected 2 groups, got {len(groups)}"
    key_12 = ("usgs.earthquakes", "2026-11-12")
    key_13 = ("usgs.earthquakes", "2026-11-13")
    assert key_12 in groups, "Missing group for 2026-11-12"
    assert key_13 in groups, "Missing group for 2026-11-13"
    assert len(groups[key_12]) == 2, "2026-11-12 group should have 2 receipt handles"
    assert len(groups[key_13]) == 1, "2026-11-13 group should have 1 receipt handle"
    print("  F7 PASS: messages grouped correctly by (table, data_date)")

    print("\n[2] Verifying duplicate job prevention...")
    from pipeline.load.submitter import _is_job_running, _running_jobs

    mock_proc = MagicMock()
    mock_proc.poll.return_value = None   # simulate running process
    _running_jobs[key_12] = mock_proc

    assert _is_job_running(key_12) is True, "Should detect running job"
    assert _is_job_running(key_13) is False, "Should not find non-running job"
    print("  F7 PASS: duplicate job prevention works")

    # Clean up
    _running_jobs.clear()

    print("\n[3] Verifying SQS load queue is accessible...")
    if settings.SQS_LOAD_QUEUE_URL:
        sqs = _client("sqs")
        a = sqs.get_queue_attributes(
            QueueUrl=settings.SQS_LOAD_QUEUE_URL,
            AttributeNames=["ApproximateNumberOfMessages"],
        )
        visible = a["Attributes"]["ApproximateNumberOfMessages"]
        print(f"  Load queue visible messages: {visible}")
        print("  F7 PASS: load queue accessible")
    else:
        print("  SKIP: SQS_LOAD_QUEUE_URL not set")

    print("\n=== F7 PASSED ===")


# --run-spark

def run_spark(table: str, data_date: str) -> None:
    """
    Run the PySpark load job for one (table, data_date).

    """
    print(f"=== SPARK LOAD: {table} / {data_date} ===\n")

    # Check Java is installed
    import subprocess
    java_check = subprocess.run(["java", "-version"], capture_output=True)
    if java_check.returncode != 0:
        print("ERROR: Java not found. Install Java 11+ from https://adoptium.net/")
        print("Then run this command again.")
        sys.exit(1)

    try:
        from pipeline.load import spark_job
    except ImportError as e:
        print(f"ERROR: Could not import spark_job: {e}")
        print("Run: .venv/Scripts/python.exe -m pip install pyspark==3.5.1")
        sys.exit(1)

    print(f"Starting Spark job for {table} / {data_date}...")
    print(f"Reading from: s3://{settings.BUCKET}/{settings.PREFIX_SORTED}/{table}/{data_date}/")
    print(f"Writing to: Snowflake {settings.SNOWFLAKE_DATABASE}.{settings.SNOWFLAKE_SCHEMA}.{settings.SNOWFLAKE_TABLE}")
    print()

    count = spark_job.run(table=table, data_date=data_date)
    print(f"\n=== Spark load complete: {count} rows written ===")


# --run-submitter

def run_submitter() -> None:
    """
    Run the full load submitter:
    reads SQS load queue → groups → runs Spark for each group.
    """
    print("=== RUNNING LOAD SUBMITTER ===\n")

    from pipeline.load.submitter import run
    result = run()

    print("\n=== LOAD SUBMITTER RESULT ===")
    print(json.dumps(result, indent=2))

    if result["groups_failed"] > 0:
        print(f"\nFAILED: {result['groups_failed']} group(s) failed.")
        sys.exit(1)
    else:
        print("\nAll groups processed successfully.")



if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Milestone 4 load tests.")
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--test-f7",
        action="store_true",
        help="Test load submitter grouping and deduplication (F7)",
    )
    group.add_argument(
        "--run-spark",
        action="store_true",
        help="Run PySpark load job for one (table, data_date)",
    )
    group.add_argument(
        "--run-submitter",
        action="store_true",
        help="Run full load submitter (reads queue, runs Spark for each group)",
    )
    p.add_argument("--table", default="usgs.earthquakes", help="Table name")
    p.add_argument("--data-date", default="", help="YYYY-MM-DD (UTC)")
    args = p.parse_args()

    if args.test_f7:
        test_f7()
    elif args.run_spark:
        if not args.data_date:
            print("ERROR: --data-date is required with --run-spark")
            sys.exit(1)
        run_spark(args.table, args.data_date)
    else:
        run_submitter()
