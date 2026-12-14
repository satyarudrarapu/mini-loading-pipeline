# ─── EventBridge Scheduler ────────────────────────────────────────────────────
# Fires every 15 minutes → starts the ingest ECS task directly.
# Senior's change: EventBridge → ECS Fargate with no Lambda in between.

resource "aws_scheduler_schedule" "ingest" {
  name       = "mini-loading-pipeline-ingest-schedule"
  group_name = "default"
  description = "Triggers USGS ingest ECS task every 15 min (no Lambda)"
  state       = "ENABLED"

  schedule_expression          = "rate(15 minutes)"
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_ecs_cluster.pipeline.arn
    role_arn = aws_iam_role.eventbridge.arn

    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.ingest.arn
      task_count          = 1
      launch_type         = "FARGATE"

      network_configuration {
        assign_public_ip = true
        subnets          = var.subnet_ids
        security_groups  = [var.security_group_id]
      }
    }
  }
}
