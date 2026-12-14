variable "aws_region" {
  description = "AWS region for all resources."
  type        = string
  default     = "ap-southeast-2"
}

variable "aws_account_id" {
  description = "AWS account ID."
  type        = string
  default     = "106217160836"
}

variable "bucket_name" {
  description = "S3 bucket for all pipeline data."
  type        = string
  default     = "mini-loading-pipeline-bucket"
}

variable "ecr_repo_name" {
  description = "ECR repository name for the ingest/sort Docker image."
  type        = string
  default     = "mini-loading-pipeline-ingest"
}

variable "ecs_cluster_name" {
  description = "ECS cluster name."
  type        = string
  default     = "mini-loading-pipeline-cluster"
}

variable "vpc_id" {
  description = "Default VPC ID."
  type        = string
  default     = "vpc-06695ce34d58359a9"
}

variable "subnet_ids" {
  description = "Subnet IDs for Fargate tasks."
  type        = list(string)
  default     = [
    "subnet-06c7542a6dfb6d624",
    "subnet-0ffe20a5e95de4bb9",
    "subnet-0423c27a27ec77ebb",
  ]
}

variable "security_group_id" {
  description = "Default security group ID for Fargate tasks."
  type        = string
  default     = "sg-093fb9070d7fd5ef4"
}
