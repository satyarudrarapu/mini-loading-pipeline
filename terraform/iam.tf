# ─── IAM Roles ────────────────────────────────────────────────────────────────
# Three roles:
#   ecs_task_role       — the container uses this to call S3, SQS, Secrets Manager
#   ecs_execution_role  — ECS uses this to pull the ECR image and write CW logs
#   eventbridge_role    — EventBridge Scheduler uses this to call ecs:RunTask

# ── ECS Task Role ──────────────────────────────────────────────────────────────
resource "aws_iam_role" "ecs_task" {
  name = "mini-loading-pipeline-ecs-task-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    Project = "mini-loading-pipeline"
  }
}

# S3 access — read and write to the pipeline bucket only.
resource "aws_iam_role_policy" "ecs_task_s3" {
  name = "mini-loading-pipeline-s3-access"
  role = aws_iam_role.ecs_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "S3BucketAccess"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:GetObjectTagging",
          "s3:PutObjectTagging",
          "s3:ListBucket",
        ]
        Resource = [
          "arn:aws:s3:::${var.bucket_name}",
          "arn:aws:s3:::${var.bucket_name}/*",
        ]
      }
    ]
  })
}

# SQS access — sort and load queues.
resource "aws_iam_role_policy" "ecs_task_sqs" {
  name = "mini-loading-pipeline-sqs-access"
  role = aws_iam_role.ecs_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "SortWorkerSQS"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:ChangeMessageVisibility",
          "sqs:GetQueueAttributes",
        ]
        Resource = [
          aws_sqs_queue.sort.arn,
          aws_sqs_queue.sort_dlq.arn,
        ]
      },
      {
        Sid    = "LoadQueueSend"
        Effect = "Allow"
        Action = [
          "sqs:SendMessage",
          "sqs:GetQueueAttributes",
        ]
        Resource = aws_sqs_queue.load.arn
      },
      {
        Sid    = "LoadDLQReceive"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:ChangeMessageVisibility",
          "sqs:GetQueueAttributes",
        ]
        Resource = aws_sqs_queue.load_dlq.arn
      }
    ]
  })
}

# CloudWatch Logs — write logs from inside containers.
resource "aws_iam_role_policy_attachment" "ecs_task_cw_logs" {
  role       = aws_iam_role.ecs_task.name
  policy_arn = "arn:aws:iam::aws:policy/CloudWatchLogsFullAccess"
}

# Secrets Manager — read the Snowflake private key.
resource "aws_iam_role_policy" "ecs_task_secrets" {
  name = "mini-loading-pipeline-secrets-access"
  role = aws_iam_role.ecs_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "ReadSnowflakeSecret"
      Effect = "Allow"
      Action = ["secretsmanager:GetSecretValue"]
      Resource = "arn:aws:secretsmanager:${var.aws_region}:${var.aws_account_id}:secret:mini-loading-pipeline/snowflake*"
    }]
  })
}

# ── ECS Execution Role ─────────────────────────────────────────────────────────
resource "aws_iam_role" "ecs_execution" {
  name = "mini-loading-pipeline-ecs-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    Project = "mini-loading-pipeline"
  }
}

resource "aws_iam_role_policy_attachment" "ecs_execution_policy" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# ── EventBridge Role ───────────────────────────────────────────────────────────
resource "aws_iam_role" "eventbridge" {
  name = "mini-loading-pipeline-eventbridge-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = {
    Project = "mini-loading-pipeline"
  }
}

resource "aws_iam_role_policy" "eventbridge_ecs" {
  name = "mini-loading-pipeline-eb-ecs-policy"
  role = aws_iam_role.eventbridge.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "RunECSTask"
        Effect   = "Allow"
        Action   = "ecs:RunTask"
        Resource = "arn:aws:ecs:${var.aws_region}:${var.aws_account_id}:task-definition/mini-loading-pipeline-ingest-task:*"
      },
      {
        Sid    = "PassRolesToECS"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          aws_iam_role.ecs_task.arn,
          aws_iam_role.ecs_execution.arn,
        ]
      }
    ]
  })
}
