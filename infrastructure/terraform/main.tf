# ============================================================
# Terraform — Serverless ETL Pipeline Infrastructure
# Provisions: S3 buckets, Lambda, Glue jobs, CloudWatch
# ============================================================

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  # Remote state — use S3 backend in production
  # backend "s3" {
  #   bucket = "your-terraform-state-bucket"
  #   key    = "serverless-etl/terraform.tfstate"
  #   region = "us-east-1"
  # }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "serverless-etl-pipeline"
      Environment = var.environment
      ManagedBy   = "terraform"
      Owner       = "data-engineering"
    }
  }
}

# ── Data sources ─────────────────────────────────────────────────────────────
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  region     = data.aws_region.current.name
  name_prefix = "etl-${var.environment}"
}
