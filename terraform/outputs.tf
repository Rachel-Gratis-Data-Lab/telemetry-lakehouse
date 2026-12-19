output "lakehouse_bucket_name" {
  description = "Name of the telemetry lakehouse bucket in LocalStack."
  value       = aws_s3_bucket.lakehouse.id
}

output "lakehouse_bucket_arn" {
  description = "ARN of the telemetry lakehouse bucket in LocalStack."
  value       = aws_s3_bucket.lakehouse.arn
}
