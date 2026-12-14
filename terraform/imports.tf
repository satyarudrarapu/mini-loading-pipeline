# ─── Import Blocks ────────────────────────────────────────────────────────────
# These tell Terraform to adopt the resources that deploy.py and deploy_sort.py
# already created. Run once with:  terraform apply
# After the first apply the import blocks are no longer needed but are safe to keep.

import {
  to = aws_s3_bucket.pipeline
  id = "mini-loading-pipeline-bucket"
}

import {
  to = aws_s3_bucket_public_access_block.pipeline
  id = "mini-loading-pipeline-bucket"
}

import {
  to = aws_ecr_repository.ingest
  id = "mini-loading-pipeline-ingest"
}

import {
  to = aws_ecs_cluster.pipeline
  id = "mini-loading-pipeline-cluster"
}

import {
  to = aws_iam_role.ecs_task
  id = "mini-loading-pipeline-ecs-task-role"
}

import {
  to = aws_iam_role.ecs_execution
  id = "mini-loading-pipeline-ecs-execution-role"
}

import {
  to = aws_iam_role.eventbridge
  id = "mini-loading-pipeline-eventbridge-role"
}

import {
  to = aws_iam_role_policy_attachment.ecs_task_cw_logs
  id = "mini-loading-pipeline-ecs-task-role/arn:aws:iam::aws:policy/CloudWatchLogsFullAccess"
}

import {
  to = aws_iam_role_policy_attachment.ecs_execution_policy
  id = "mini-loading-pipeline-ecs-execution-role/arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

import {
  to = aws_sqs_queue.sort_dlq
  id = "https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-sort-dlq"
}

import {
  to = aws_sqs_queue.sort
  id = "https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-sort"
}

import {
  to = aws_sqs_queue.load
  id = "https://sqs.ap-southeast-2.amazonaws.com/106217160836/mini-loading-pipeline-load"
}

import {
  to = aws_cloudwatch_log_group.ingest
  id = "/ecs/mini-loading-pipeline-ingest"
}

import {
  to = aws_cloudwatch_log_group.sort
  id = "/ecs/mini-loading-pipeline-sort"
}

import {
  to = aws_cloudwatch_metric_alarm.sort_dlq
  id = "mini-loading-pipeline-sort-dlq-alarm"
}

import {
  to = aws_scheduler_schedule.ingest
  id = "default/mini-loading-pipeline-ingest-schedule"
}
