# ─── CloudWatch Alarm — DLQ (N2: Fail Loud) ───────────────────────────────────
# Fires when the sort DLQ holds at least one message.
# A message in the DLQ means the sort worker failed 5 times on that object —
# which is the signal to investigate. Requirement N2.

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
