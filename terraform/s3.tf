# ─── S3 Bucket ────────────────────────────────────────────────────────────────
# Single bucket for all pipeline data: raw/, sorted/, and nothing else.
# Public access is fully blocked (project security rule).

resource "aws_s3_bucket" "pipeline" {
  bucket = var.bucket_name

  tags = {
    Project = "mini-loading-pipeline"
    Stage   = "all"
  }
}

resource "aws_s3_bucket_public_access_block" "pipeline" {
  bucket = aws_s3_bucket.pipeline.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# S3 event notification: every object created under raw/ sends a message
# to the sort SQS queue (F3).
resource "aws_s3_bucket_notification" "raw_to_sort" {
  bucket = aws_s3_bucket.pipeline.id

  queue {
    id            = "RawObjectCreatedToSortQueue"
    queue_arn     = aws_sqs_queue.sort.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "raw/"
  }

  # Notification config depends on the SQS policy that allows S3 to publish.
  depends_on = [aws_sqs_queue_policy.sort_allow_s3]
}
