terraform {
  required_version = ">= 1.17.3"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
  # Credentials come from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY /
  # AWS_SESSION_TOKEN environment variables exported before running terraform.
  # Do not set profile here — it conflicts with env-var credentials on the
  # new AWS experience where tokens are short-lived STS sessions.
}
