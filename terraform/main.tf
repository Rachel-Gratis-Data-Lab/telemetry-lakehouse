locals {
  common_tags = merge(
    {
      Project     = "telemetry-lakehouse"
      Environment = var.environment
      ManagedBy   = "terraform"
    },
    var.tags,
  )
}

# Baseline telemetry lakehouse bucket (LocalStack IaC target).
resource "aws_s3_bucket" "lakehouse" {
  bucket = var.lakehouse_bucket_name
}

# Versioning keeps overwritten/deleted objects recoverable (zero-data-loss).
resource "aws_s3_bucket_versioning" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
