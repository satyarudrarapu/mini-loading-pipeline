from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone

import boto3

from pipeline import settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

MAX_MESSAGES = 10

WAIT_SECONDS  = 20

# Track in-flight jobs to satisfy F7:
# "does not start a second run for a group that already has a running job"

_running_jobs: dict = {}

def _make_sqs_client():
    
    inside_ecs = bool(
        os.environ.get("ECS_CONTAINER_METADATA_URI") or
        os.environ.get("ECS_CONTAINER_METADATA_URI_V4")
    )
    has_key = bool(os.environ.get("AWS_ACCESS_KEY_ID"))
    use_profile = (
        None
        if inside_ecs or has_key
        else (settings.AWS_PROFILE or None)
    )
    return boto3.Session(
        profile_name=use_profile,
        region_name=settings.AWS_REGION,
    ).client("sqs")


def _drain_load_queue(sqs) -> list[dict]:
   
    all_messages = []
    empty_polls = 0

    while empty_polls < 3:
        resp = sqs.receive_message(
            QueueUrl=settings.SQS_LOAD_QUEUE_URL,
            MaxNumberOfMessages=MAX_MESSAGES,
            WaitTimeSeconds=WAIT_SECONDS,
        )
        messages = resp.get("Messages", [])
        if not messages:
            empty_polls += 1
            continue
        empty_polls = 0
        all_messages.extend(messages)

    return all_messages


def _group_messages(messages: list[dict], sqs, queue_url: str) -> dict[tuple, list]:
    
    groups: dict[tuple, list] = defaultdict(list)
    for msg in messages:
        try:
            body = json.loads(msg["Body"])
            key = (body["table"], body["data_date"])
            groups[key].append(msg["ReceiptHandle"])
        except (KeyError, json.JSONDecodeError) as e:
            logger.warning(json.dumps({
                "event": "load_message_parse_error",
                "error": str(e),
                "body_preview": msg["Body"][:200],
            }))
            # Return the message to the queue immediately with visibility
            # timeout 0 so SQS counts this as a completed receive attempt.
            # After maxReceiveCount (5) attempts SQS moves it to the load DLQ.
            try:
                sqs.change_message_visibility(
                    QueueUrl=queue_url,
                    ReceiptHandle=msg["ReceiptHandle"],
                    VisibilityTimeout=0,
                )
            except Exception as vis_exc:
                logger.warning(json.dumps({
                    "event": "load_message_visibility_reset_failed",
                    "error": str(vis_exc),
                }))
    return dict(groups)


def _is_job_running(key: tuple) -> bool:
   
    if key not in _running_jobs:
        return False
    proc = _running_jobs[key]
    if proc.poll() is None:
        return True   # still running
    # Job finished â€” remove from tracking
    del _running_jobs[key]
    return False


def _start_spark_job(table: str, data_date: str) -> subprocess.Popen:
   
    cmd = [
        sys.executable, "-m", "pipeline.load.spark_job",
        "--table", table,
        "--data-date", data_date,
    ]
    # Pass current env (includes AWS credentials) to the subprocess
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    logger.info(json.dumps({
        "event": "spark_job_started",
        "table": table,
        "data_date": data_date,
        "pid": proc.pid,
    }))
    return proc


def _delete_messages(sqs, receipt_handles: list[str]) -> None:
   
    for i in range(0, len(receipt_handles), 10):
        batch = receipt_handles[i:i + 10]
        entries = [
            {"Id": str(j), "ReceiptHandle": rh}
            for j, rh in enumerate(batch)
        ]
        sqs.delete_message_batch(
            QueueUrl=settings.SQS_LOAD_QUEUE_URL,
            Entries=entries,
        )


def run() -> dict:
   
    if not settings.SQS_LOAD_QUEUE_URL:
        raise EnvironmentError(
            "SQS_LOAD_QUEUE_URL is not set. "
            "Run scripts/deploy_sort.py to create the queues."
        )

    sqs = _make_sqs_client()

    logger.info(json.dumps({
        "event": "load_submitter_started",
        "queue": settings.SQS_LOAD_QUEUE_URL,
        "start_time": datetime.now(tz=timezone.utc).isoformat(),
    }))

    # 1. Drain the queue
    messages = _drain_load_queue(sqs)
    logger.info(json.dumps({
        "event": "load_queue_drained",
        "message_count": len(messages),
    }))

    if not messages:
        logger.info(json.dumps({"event": "load_queue_empty"}))
        return {"groups_processed": 0, "groups_skipped": 0, "groups_failed": 0}

    # 2. Group by (table, data_date)
    groups = _group_messages(messages, sqs, settings.SQS_LOAD_QUEUE_URL)
    logger.info(json.dumps({
        "event": "load_groups_identified",
        "group_count": len(groups),
        "groups": [f"{t}/{d}" for t, d in groups.keys()],
    }))

    processed = 0
    skipped = 0
    failed = 0

    # 3. Process each group
    for (table, data_date), receipt_handles in groups.items():

        # F7 â€” do not start a second run if one is already running
        if _is_job_running((table, data_date)):
            logger.info(json.dumps({
                "event": "load_job_already_running",
                "table": table,
                "data_date": data_date,
            }))
            skipped += 1
            continue

        # Start the Spark job
        proc = _start_spark_job(table, data_date)
        _running_jobs[(table, data_date)] = proc

        # Wait for it to complete (synchronous)
        stdout_output, _ = proc.communicate()
        exit_code = proc.returncode

        # Print Spark output so user can see progress
        if stdout_output:
            for line in stdout_output.strip().splitlines():
                print("  [spark]", line)

        if exit_code == 0:
            # Success â€” delete messages from queue
            _delete_messages(sqs, receipt_handles)
            logger.info(json.dumps({
                "event": "load_job_completed",
                "table": table,
                "data_date": data_date,
                "messages_deleted": len(receipt_handles),
            }))
            processed += 1
        else:
            # Failure â€” leave messages in queue, SQS will redeliver (N2)
            logger.error(json.dumps({
                "event": "load_job_failed",
                "table": table,
                "data_date": data_date,
                "exit_code": exit_code,
            }))
            failed += 1

        # Remove from running tracking
        _running_jobs.pop((table, data_date), None)

    summary = {
        "groups_processed": processed,
        "groups_skipped":   skipped,
        "groups_failed":    failed,
    }
    logger.info(json.dumps({"event": "load_submitter_done", **summary}))
    return summary


if __name__ == "__main__":
    try:
        result = run()
        print(json.dumps(result, indent=2))
        sys.exit(0 if result["groups_failed"] == 0 else 1)
    except Exception as exc:
        logger.error(json.dumps({
            "event": "load_submitter_error",
            "error": str(exc),
            "error_type": type(exc).__name__,
        }))
        sys.exit(1)
