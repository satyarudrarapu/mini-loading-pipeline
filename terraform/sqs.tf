# ─── SQS Queues ───────────────────────────────────────────────────────────────
# Four queues total:
#   sort-dlq  — dead-letter queue for the sort queue (after 5 failed receives)
#   sort      — receives one message per raw S3 object (F3)
#   load-dlq  — dead-letter queue for the load queue (after 5 failed receives)
#   load      — receives one message per sorted object (F6)

# ── Sort DLQ ───────────────────────────────────────────────────────────────────
resource "aws_sqs_queue" "sort_dlq" {
  name                       = "mini-loading-pipeline-sort-dlq"
  message_retention_seconds  = 1209600  # 14 days
  visibility_timeout_seconds = 60

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "sort"
  }
}

# ── Sort Queue ─────────────────────────────────────────────────────────────────
resource "aws_sqs_queue" "sort" {
  name                       = "mini-loading-pipeline-sort"
  visibility_timeout_seconds = 60
  message_retention_seconds  = 1209600  # 14 days
  receive_wait_time_seconds  = 20       # long-poll

  redrive_policy = jsonencode({
    maxReceiveCount     = 5
    deadLetterTargetArn = aws_sqs_queue.sort_dlq.arn
  })

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "sort"
  }
}

# ── Load DLQ ───────────────────────────────────────────────────────────────────
# Receives load messages that the submitter failed to process 5 times.
# Mirrors the sort DLQ pattern exactly — same retention, same max receives.
# A message here means the Spark job failed repeatedly for a (table, date) group.
resource "aws_sqs_queue" "load_dlq" {
  name                       = "mini-loading-pipeline-load-dlq"
  message_retention_seconds  = 1209600  # 14 days
  visibility_timeout_seconds = 300      # matches load queue visibility timeout

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "load"
  }
}

# ── Load Queue ─────────────────────────────────────────────────────────────────
resource "aws_sqs_queue" "load" {
  name                       = "mini-loading-pipeline-load"
  visibility_timeout_seconds = 300      # 5 min — covers Spark job startup time
  message_retention_seconds  = 1209600  # 14 days
  receive_wait_time_seconds  = 20

  redrive_policy = jsonencode({
    maxReceiveCount     = 5
    deadLetterTargetArn = aws_sqs_queue.load_dlq.arn
  })

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "load"
  }
}

# ── S3 → Sort queue policy ─────────────────────────────────────────────────────
# Allow S3 to publish to the sort queue (required for S3 event notifications).
resource "aws_sqs_queue_policy" "sort_allow_s3" {
  queue_url = aws_sqs_queue.sort.url

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AllowS3ToPublishToSortQueue"
        Effect    = "Allow"
        Principal = { Service = "s3.amazonaws.com" }
        Action    = "SQS:SendMessage"
        Resource  = aws_sqs_queue.sort.arn
        Condition = {
          ArnLike = {
            "aws:SourceArn" = "arn:aws:s3:::${var.bucket_name}"
          }
        }
      }
    ]
  })
}
