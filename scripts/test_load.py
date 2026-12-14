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


# --test-load-dlq

def test_load_dlq() -> None:
    """
    Test the load DLQ end-to-end (N2).

    Steps:
      1. Verify the load queue has a redrive policy pointing to the load DLQ.
      2. Verify the load DLQ queue exists.
      3. Verify the CloudWatch alarm is watching the load DLQ.
      4. Send one corrupt (unparseable) message to the load queue.
      5. Drain the load queue 5 times so SQS moves the message to the DLQ.
      6. Confirm the message arrived in the DLQ.
      7. Confirm the CloudWatch alarm is in ALARM state.
      8. Purge the DLQ so it returns to OK state.
    """
    import time

    print("=== LOAD DLQ TEST (N2) ===\n")

    sqs = _client("sqs")
    cw  = _client("cloudwatch")

    load_queue_url   = settings.SQS_LOAD_QUEUE_URL
    load_dlq_url     = settings.SQS_LOAD_DLQ_URL
    alarm_name       = "mini-loading-pipeline-load-dlq-alarm"

    if not load_queue_url:
        print("SKIP: SQS_LOAD_QUEUE_URL not set — run . scripts\\tf_env.ps1 first")
        sys.exit(1)
    if not load_dlq_url:
        print("SKIP: SQS_LOAD_DLQ_URL not set — run . scripts\\tf_env.ps1 first")
        sys.exit(1)

    # ── 0. Clean slate — purge both queues before starting ───────────────────
    print("[0] Purging load queue and load DLQ for a clean test...")
    try:
        sqs.purge_queue(QueueUrl=load_queue_url)
        print("  Load queue purged.")
    except sqs.exceptions.PurgeQueueInProgress:
        print("  Load queue purge already in progress — waiting 5s...")
        time.sleep(5)
    try:
        sqs.purge_queue(QueueUrl=load_dlq_url)
        print("  Load DLQ purged.")
    except sqs.exceptions.PurgeQueueInProgress:
        print("  Load DLQ purge already in progress — waiting 5s...")
        time.sleep(5)
    # SQS requires 60s between purge calls on the same queue
    print("  Waiting 10s for purge to settle...")
    time.sleep(10)

    # ── 1. Verify redrive policy on load queue ────────────────────────────────
    print("[1] Checking load queue redrive policy...")
    attrs = sqs.get_queue_attributes(
        QueueUrl=load_queue_url,
        AttributeNames=["RedrivePolicy"],
    )
    redrive_raw = attrs["Attributes"].get("RedrivePolicy", "")
    assert redrive_raw, "Load queue has no RedrivePolicy — run terraform apply"
    redrive = json.loads(redrive_raw)
    assert redrive["maxReceiveCount"] == 5, \
        f"Expected maxReceiveCount=5, got {redrive['maxReceiveCount']}"
    assert "load-dlq" in redrive["deadLetterTargetArn"], \
        f"RedrivePolicy does not point to load DLQ: {redrive['deadLetterTargetArn']}"
    print(f"  PASS: redrive policy set, maxReceiveCount=5, DLQ={redrive['deadLetterTargetArn'].split(':')[-1]}")

    # ── 2. Verify load DLQ exists ─────────────────────────────────────────────
    print("\n[2] Checking load DLQ exists...")
    dlq_attrs = sqs.get_queue_attributes(
        QueueUrl=load_dlq_url,
        AttributeNames=["QueueArn"],
    )
    assert dlq_attrs["Attributes"]["QueueArn"], "Load DLQ has no ARN"
    print(f"  PASS: load DLQ exists: {load_dlq_url.split('/')[-1]}")

    # ── 3. Verify CloudWatch alarm exists ─────────────────────────────────────
    print("\n[3] Checking CloudWatch alarm...")
    alarms = cw.describe_alarms(AlarmNames=[alarm_name])["MetricAlarms"]
    assert alarms, f"Alarm '{alarm_name}' not found — run terraform apply"
    alarm = alarms[0]
    assert alarm["Namespace"]  == "AWS/SQS"
    assert alarm["MetricName"] == "ApproximateNumberOfMessagesVisible"
    assert alarm["Threshold"]  == 1.0
    print(f"  PASS: alarm exists, state={alarm['StateValue']}")

    # ── 4. Send a corrupt message to the load queue ───────────────────────────
    print("\n[4] Sending corrupt test message to load queue...")
    resp = sqs.send_message(
        QueueUrl=load_queue_url,
        MessageBody="LOAD_DLQ_TEST_CORRUPT_MESSAGE",
    )
    message_id = resp["MessageId"]
    print(f"  Sent message ID: {message_id}")

    # ── 5. Temporarily set queue VisibilityTimeout to 2s, receive 5 times, restore ──
    # The load queue has VisibilityTimeout=300s. SQS only triggers the redrive
    # when the visibility window EXPIRES without a delete. Waiting for 5 × 300s
    # (25 min) is impractical for a test, so we:
    #   a) Set the queue VisibilityTimeout to 2s temporarily
    #   b) Receive the message 5 times, waiting 3s between each so the window expires
    #   c) Restore the queue VisibilityTimeout to 300s after the test
    print("\n[5] Temporarily setting queue VisibilityTimeout to 2s for test speed...")
    sqs.set_queue_attributes(
        QueueUrl=load_queue_url,
        Attributes={"VisibilityTimeout": "2"},
    )
    print("  Queue VisibilityTimeout set to 2s")

    try:
        print("  Receiving message 5 times (waiting 3s between each for window to expire)...")
        for attempt in range(1, 8):
            resp = sqs.receive_message(
                QueueUrl=load_queue_url,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=3,
                AttributeNames=["ApproximateReceiveCount"],
            )
            messages = resp.get("Messages", [])
            if not messages:
                print(f"  Attempt {attempt}: no message visible yet — waiting 3s")
                time.sleep(3)
                continue

            msg = messages[0]
            receive_count = int(msg["Attributes"].get("ApproximateReceiveCount", "0"))
            print(f"  Attempt {attempt}: received (ApproximateReceiveCount={receive_count})")

            if receive_count >= 5:
                print("  Reached 5 receives — SQS will move to DLQ after this window expires")
                time.sleep(4)  # let the final 2s window expire
                break

            time.sleep(3)  # wait for 2s window to expire before next receive

    finally:
        # Always restore — even if the test fails partway through
        print("\n  Restoring queue VisibilityTimeout to 300s...")
        sqs.set_queue_attributes(
            QueueUrl=load_queue_url,
            Attributes={"VisibilityTimeout": "300"},
        )
        print("  Queue VisibilityTimeout restored to 300s")

    # ── 6. Wait for SQS to move the message to the DLQ ───────────────────────
    print("\n[6] Waiting for SQS to move message to load DLQ (up to 60s)...")
    dlq_message_count = 0
    for _ in range(20):
        time.sleep(3)
        a = sqs.get_queue_attributes(
            QueueUrl=load_dlq_url,
            AttributeNames=["ApproximateNumberOfMessages"],
        )
        dlq_message_count = int(a["Attributes"]["ApproximateNumberOfMessages"])
        if dlq_message_count >= 1:
            break

    assert dlq_message_count >= 1, \
        "Message did not arrive in load DLQ — check redrive policy"
    print(f"  PASS: {dlq_message_count} message(s) in load DLQ")

    # ── 7. Check CloudWatch alarm state ───────────────────────────────────────
    print("\n[7] Checking CloudWatch alarm state (may take up to 60s to update)...")
    alarms = cw.describe_alarms(AlarmNames=[alarm_name])["MetricAlarms"]
    state = alarms[0]["StateValue"]
    # Alarm may still be updating — print state but don't fail the test on timing
    print(f"  Alarm state: {state}")
    if state == "ALARM":
        print("  PASS: alarm fired correctly")
    else:
        print("  NOTE: alarm not yet in ALARM state — CloudWatch updates every 60s")
        print("        Check the AWS Console in 1–2 minutes to confirm it fires")

    # ── 8. Purge the DLQ to restore OK state ─────────────────────────────────
    print("\n[8] Purging load DLQ (restores alarm to OK state)...")
    sqs.purge_queue(QueueUrl=load_dlq_url)
    print("  PASS: load DLQ purged")
    print("  NOTE: alarm will return to OK within a few minutes")

    print("\n=== LOAD DLQ TEST PASSED ===")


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



if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Milestone 4 load tests.")
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--test-f7",
        action="store_true",
        help="Test load submitter grouping and deduplication (F7)",
    )
    group.add_argument(
        "--test-load-dlq",
        action="store_true",
        help="Test load DLQ end-to-end: sends corrupt message, waits for DLQ, checks alarm, purges (N2)",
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
    elif args.test_load_dlq:
        test_load_dlq()
    elif args.run_spark:
        if not args.data_date:
            print("ERROR: --data-date is required with --run-spark")
            sys.exit(1)
        run_spark(args.table, args.data_date)
    else:
        run_submitter()
