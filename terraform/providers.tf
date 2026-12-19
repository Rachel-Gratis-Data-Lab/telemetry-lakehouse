# ------------------------------------------------------------------------------
# AWS provider -> LocalStack ONLY (http://localhost:4566 by default).
#
# Dual local S3 setup:
#   - LocalStack (:4566) is the Terraform/IaC validation target. Resources here
#     prove the IaC; no pipeline data lives in LocalStack.
#   - RustFS (:9000, console :9001) is the local S3-compatible store for Delta
#     Lake tables and file inspection. Terraform does NOT manage RustFS.
#
# LOCALSTACK_AUTH_TOKEN (LocalStack Hobby plan) is read by the LocalStack
# container from .env via docker-compose.yml. Terraform never sees it; do not
# add it as a Terraform variable.
# ------------------------------------------------------------------------------

provider "aws" {
  region = var.aws_region

  # LocalStack dummy credentials (same placeholders as .env.example). Not secrets.
  access_key = "test"
  secret_key = "test"

  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  # Path-style URLs (localhost:4566/<bucket>) avoid wildcard DNS for local dev.
  s3_use_path_style = true

  # Only S3 is enabled in LocalStack (SERVICES=s3 in docker-compose.yml).
  endpoints {
    s3 = var.localstack_endpoint
  }

  default_tags {
    tags = local.common_tags
  }
}
