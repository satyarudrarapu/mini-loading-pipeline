# ─── CloudWatch Alarms — DLQs (N2: Fail Loud) ────────────────────────────────

# Sort DLQ alarm — fires when sort worker fails to process an object 5 times.
# A message here means no sort rule matched or S3 copy failed repeatedly.
resource "aws_cloudwatch_metric_alarm" "sort_dlq" {
  alarm_name          = "mini-loading-pipeline-sort-dlq-alarm"
  alarm_description   = "Fires when the sort DLQ holds a message (N2 — fail loud). Check /ecs/mini-loading-pipeline-sort CloudWatch logs."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.sort_dlq.name
  }

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "sort"
  }
}

# Load DLQ alarm — fires when the Spark submitter fails to process a
# (table, date) group 5 times. A message here means the Spark job is
# crashing repeatedly and needs investigation.
resource "aws_cloudwatch_metric_alarm" "load_dlq" {
  alarm_name          = "mini-loading-pipeline-load-dlq-alarm"
  alarm_description   = "Fires when the load DLQ holds a message (N2 — fail loud). Check Spark job logs for the failing (table, date) group."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.load_dlq.name
  }

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "load"
  }
}
