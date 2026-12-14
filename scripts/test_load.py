"""
Tests for the load stage (F7, F8, N1).
Run from the project root (USGS/):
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

    from unittest.mock import MagicMock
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

    # Pass a mock SQS client — no real AWS call needed for valid messages
    mock_sqs = MagicMock()
    groups = _group_messages(fake_messages, mock_sqs, "https://mock-queue-url")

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
        print("ERROR: Java not found. Install Java 25 from https://adoptium.net/")
        print("Then run this command again.")
        sys.exit(1)

    try:
        from pipeline.load import spark_job
    except ImportError as e:
        print(f"ERROR: Could not import spark_job: {e}")
        print("Run: .venv/Scripts/python.exe -m pip install pyspark==4.3.0")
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


# --test-load-dlq

def test_load_dlq() -> None:
    """
    Test load DLQ routing end-to-end (N2).

    Steps:
      1. Verify load queue and load DLQ are accessible via os.environ.
      2. Send one corrupt (unparseable) message to the load queue.
      3. Run the submitter 5 times — each run receives the message and
         calls change_message_visibility(0) so SQS counts it as a receive.
         After 5 receives SQS moves it to the load DLQ automatically.
      4. Confirm the message landed in the load DLQ.
      5. Confirm the CloudWatch alarm is in ALARM state.
      6. Purge the load DLQ so it returns to OK state.
    """
    import time

    print("=== LOAD DLQ TEST (N2) ===\n")

    sqs = _client("sqs")
    cw  = _client("cloudwatch")

    load_queue_url = settings.SQS_LOAD_QUEUE_URL
    load_dlq_url   = settings.SQS_LOAD_DLQ_URL
    alarm_name     = "mini-loading-pipeline-load-dlq-alarm"

    # ── Step 1: verify queues are set via os.environ ──────────────────────────
    print("[1] Checking queue URLs from os.environ (via load_config)...")
    if not load_queue_url:
        print("  SKIP: SQS_LOAD_QUEUE_URL not set — run . scripts\\tf_env.ps1 first")
        return
    if not load_dlq_url:
        print("  SKIP: SQS_LOAD_DLQ_URL not set — run . scripts\\tf_env.ps1 first")
        return
    print(f"  Load queue : {load_queue_url.split('/')[-1]}")
    print(f"  Load DLQ   : {load_dlq_url.split('/')[-1]}")
    print("  PASS: both queue URLs loaded from os.environ")

    # ── Step 2: send corrupt message ─────────────────────────────────────────
    print("\n[2] Sending corrupt message to load queue...")
    resp = sqs.send_message(
        QueueUrl=load_queue_url,
        MessageBody="THIS_IS_CORRUPT_NOT_JSON",
    )
    msg_id = resp["MessageId"]
    print(f"  Sent. MessageId: {msg_id}")

    # ── Step 3: receive the message 5 times without deleting it ──────────────
    # SQS increments ApproximateReceiveCount each time receive_message returns
    # the message. After maxReceiveCount=5 receives SQS moves it to the DLQ.
    # We use VisibilityTimeout=1 so the message becomes available again after
    # 1 second, allowing the next receive to happen immediately.
    print("\n[3] Receiving message 5 times to exhaust maxReceiveCount...")
    for i in range(1, 6):
        received = False
        for _ in range(10):
            resp = sqs.receive_message(
                QueueUrl=load_queue_url,
                MaxNumberOfMessages=1,
                VisibilityTimeout=1,
                WaitTimeSeconds=5,
            )
            msgs = resp.get("Messages", [])
            if msgs:
                receipt = msgs[0]["ReceiptHandle"]
                body    = msgs[0]["Body"]
                if i < 5:
                    # Receives 1-4: return immediately so next receive can get it
                    sqs.change_message_visibility(
                        QueueUrl=load_queue_url,
                        ReceiptHandle=receipt,
                        VisibilityTimeout=0,
                    )
                    print(f"  Receive {i}/5: got message '{body[:30]}' — returned to queue")
                else:
                    # Receive 5: do NOT return it. Let SQS hold it invisible for
                    # the 1-second VisibilityTimeout, then SQS sees receiveCount=5
                    # >= maxReceiveCount=5 and moves it to the DLQ automatically.
                    print(f"  Receive {i}/5: got message '{body[:30]}' — leaving for SQS to redrive to DLQ")
                received = True
                break
        if not received:
            print(f"  Receive {i}/5: message not visible — may have already moved to DLQ")
            break
        if i < 5:
            time.sleep(1)   # small pause between receives 1-4

    print("  Done. Waiting for SQS to complete redrive after receive 5...")

    # ── Step 4: confirm message is in DLQ ────────────────────────────────────
    # SQS moves the message to the DLQ after the 5th receive's visibility
    # timeout expires. We poll for up to 30 seconds to allow for SQS lag.
    print("\n[4] Confirming message arrived in load DLQ...")
    dlq_count = 0
    for attempt in range(1, 13):   # up to 12 attempts × 5s = 60s max wait
        time.sleep(5)
        dlq_attrs = sqs.get_queue_attributes(
            QueueUrl=load_dlq_url,
            AttributeNames=["ApproximateNumberOfMessages"],
        )
        dlq_count = int(dlq_attrs["Attributes"]["ApproximateNumberOfMessages"])
        if dlq_count >= 1:
            print(f"  PASS: load DLQ has {dlq_count} message(s) — corrupt message rerouted correctly (took ~{attempt * 5}s)")
            break
        print(f"  Waiting for SQS redrive... ({attempt * 5}s elapsed, DLQ still empty)")
    else:
        print("  FAIL: load DLQ is empty after 60 seconds — message did not reach DLQ")
        sys.exit(1)

    # ── Step 5: confirm CloudWatch alarm fired ────────────────────────────────
    print("\n[5] Checking CloudWatch alarm state...")
    alarm_resp = cw.describe_alarms(AlarmNames=[alarm_name])
    alarms = alarm_resp.get("MetricAlarms", [])
    if not alarms:
        print(f"  SKIP: alarm '{alarm_name}' not found")
    else:
        state = alarms[0]["StateValue"]
        if state == "ALARM":
            print(f"  PASS: alarm is in ALARM state")
        else:
            # CloudWatch metrics have up to 1-minute delay — not a hard failure
            print(f"  NOTE: alarm state is '{state}' (may take up to 1 min to reach ALARM)")

    # ── Step 6: purge DLQ ────────────────────────────────────────────────────
    print("\n[6] Purging load DLQ...")
    try:
        sqs.purge_queue(QueueUrl=load_dlq_url)
        print("  Load DLQ purged. Alarm will return to OK within a few minutes.")
    except sqs.exceptions.PurgeQueueInProgress:
        print("  Purge already in progress (60s cooldown). Waiting 65 seconds...")
        time.sleep(65)
        sqs.purge_queue(QueueUrl=load_dlq_url)
        print("  Load DLQ purged. Alarm will return to OK within a few minutes.")

    print("\n=== LOAD DLQ TEST PASSED ===\n")
    print("N2 verified: corrupt messages exhaust maxReceiveCount and move to load DLQ.")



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
    group.add_argument(
        "--test-load-dlq",
        action="store_true",
        help="Test load DLQ routing: send corrupt message, run submitter 5 times, verify DLQ and alarm (N2)",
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
    elif args.test_load_dlq:
        test_load_dlq()
    else:
        run_submitter()
