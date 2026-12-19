variable "aws_region" {
  description = "AWS region for the LocalStack provider (matches AWS_REGION in .env.example)."
  type        = string
  default     = "us-east-1"
}

variable "localstack_endpoint" {
  description = "LocalStack edge endpoint (matches LOCALSTACK_ENDPOINT in .env.example)."
  type        = string
  default     = "http://localhost:4566"
}

variable "lakehouse_bucket_name" {
  description = "Telemetry lakehouse bucket name in LocalStack (same name as RUSTFS_BUCKET in .env.example)."
  type        = string
  default     = "telemetry-lakehouse"

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.lakehouse_bucket_name))
    error_message = "Bucket name must be 3-63 chars of lowercase letters, digits, '.' or '-', starting and ending with a letter or digit."
  }
}

variable "environment" {
  description = "Environment name applied as the Environment tag."
  type        = string
  default     = "local"
}

variable "tags" {
  description = "Extra tags merged over the base project tags."
  type        = map(string)
  default     = {}
}
