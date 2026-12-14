# ─── Outputs ──────────────────────────────────────────────────────────────────
# Printed after terraform apply. Useful for copy-pasting into settings or docs.

output "s3_bucket" {
  description = "Pipeline S3 bucket name."
  value       = aws_s3_bucket.pipeline.bucket
}

output "ecr_repo_url" {
  description = "ECR repository URL for docker push."
  value       = aws_ecr_repository.ingest.repository_url
}

output "ecs_cluster_arn" {
  description = "ECS cluster ARN."
  value       = aws_ecs_cluster.pipeline.arn
}

output "sqs_sort_queue_url" {
  description = "Sort SQS queue URL — set as SQS_SORT_QUEUE_URL env var."
  value       = aws_sqs_queue.sort.url
}

output "sqs_sort_dlq_url" {
  description = "Sort DLQ URL — set as SQS_SORT_DLQ_URL env var."
  value       = aws_sqs_queue.sort_dlq.url
}

output "sqs_load_queue_url" {
  description = "Load SQS queue URL — set as SQS_LOAD_QUEUE_URL env var."
  value       = aws_sqs_queue.load.url
}

output "ingest_task_definition_arn" {
  description = "Ingest ECS task definition ARN."
  value       = aws_ecs_task_definition.ingest.arn
}

output "sort_task_definition_arn" {
  description = "Sort ECS task definition ARN."
  value       = aws_ecs_task_definition.sort.arn
}

output "eventbridge_schedule_arn" {
  description = "EventBridge schedule ARN."
  value       = aws_scheduler_schedule.ingest.arn
}

output "dlq_alarm_name" {
  description = "CloudWatch DLQ alarm name."
  value       = aws_cloudwatch_metric_alarm.sort_dlq.alarm_name
}
