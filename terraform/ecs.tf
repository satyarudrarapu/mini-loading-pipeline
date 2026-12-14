# ─── ECS Cluster ──────────────────────────────────────────────────────────────
resource "aws_ecs_cluster" "pipeline" {
  name = var.ecs_cluster_name

  tags = {
    Project = "mini-loading-pipeline"
  }
}

# ─── CloudWatch Log Groups ─────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "ingest" {
  name              = "/ecs/mini-loading-pipeline-ingest"
  retention_in_days = 30

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "ingest"
  }
}

resource "aws_cloudwatch_log_group" "sort" {
  name              = "/ecs/mini-loading-pipeline-sort"
  retention_in_days = 30

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "sort"
  }
}

# ─── Ingest Task Definition ────────────────────────────────────────────────────
# Runs pipeline/ingest/worker.py — downloads USGS feed, uploads to S3.
# Triggered by EventBridge every 15 minutes.
resource "aws_ecs_task_definition" "ingest" {
  family                   = "mini-loading-pipeline-ingest-task"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  task_role_arn            = aws_iam_role.ecs_task.arn
  execution_role_arn       = aws_iam_role.ecs_execution.arn

  container_definitions = jsonencode([
    {
      name      = "ingest-worker"
      image     = "${aws_ecr_repository.ingest.repository_url}:latest"
      essential = true
      command   = ["python", "-m", "pipeline.ingest.worker"]

      environment = [
        { name = "PIPELINE_BUCKET", value = var.bucket_name },
        { name = "AWS_REGION",      value = var.aws_region  },
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.ingest.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "ingest"
        }
      }
    }
  ])

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "ingest"
  }
}

# ─── Sort Task Definition ──────────────────────────────────────────────────────
# Runs pipeline/sort/worker.py — long-polls sort queue, copies raw→sorted.
# Started manually or on a schedule when processing is needed.
resource "aws_ecs_task_definition" "sort" {
  family                   = "mini-loading-pipeline-sort-task"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  task_role_arn            = aws_iam_role.ecs_task.arn
  execution_role_arn       = aws_iam_role.ecs_execution.arn

  container_definitions = jsonencode([
    {
      name      = "sort-worker"
      image     = "${aws_ecr_repository.ingest.repository_url}:latest"
      essential = true
      command   = ["python", "-m", "pipeline.sort.worker"]

      environment = [
        { name = "PIPELINE_BUCKET",    value = var.bucket_name },
        { name = "AWS_REGION",         value = var.aws_region  },
        { name = "SQS_SORT_QUEUE_URL", value = aws_sqs_queue.sort.url },
        { name = "SQS_LOAD_QUEUE_URL", value = aws_sqs_queue.load.url },
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.sort.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "sort"
        }
      }
    }
  ])

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "sort"
  }
}
