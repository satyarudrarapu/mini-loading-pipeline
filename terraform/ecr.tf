# ─── ECR Repository ───────────────────────────────────────────────────────────
# Stores the Docker image used by both the ingest and sort ECS tasks.
# scan_on_push catches known CVEs in the image layers automatically.

resource "aws_ecr_repository" "ingest" {
  name                 = var.ecr_repo_name
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "ingest"
  }
}
