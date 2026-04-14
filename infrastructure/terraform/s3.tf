# ── S3 Buckets ───────────────────────────────────────────────────────────────

# Raw ingestion bucket — where source systems drop files
resource "aws_s3_bucket" "raw" {
  bucket = "${local.name_prefix}-raw-${local.account_id}"
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    id     = "expire-raw-after-90-days"
    status = "Enabled"
    expiration { days = 90 }
    filter { prefix = "raw/" }
  }
  rule {
    id     = "expire-quarantine-after-30-days"
    status = "Enabled"
    expiration { days = 30 }
    filter { prefix = "quarantine/" }
  }
}

# Processed bucket — Parquet output, Snowpipe reads from here
resource "aws_s3_bucket" "processed" {
  bucket = "${local.name_prefix}-processed-${local.account_id}"
}

resource "aws_s3_bucket_lifecycle_configuration" "processed" {
  bucket = aws_s3_bucket.processed.id
  rule {
    id     = "transition-to-ia-after-30-days"
    status = "Enabled"
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    filter { prefix = "processed/" }
  }
}

# Quarantine bucket — invalid files for inspection
resource "aws_s3_bucket" "quarantine" {
  bucket = "${local.name_prefix}-quarantine-${local.account_id}"
}

# Glue scripts bucket — stores PySpark job scripts
resource "aws_s3_bucket" "glue_scripts" {
  bucket = "${local.name_prefix}-glue-scripts-${local.account_id}"
}

# Upload Glue scripts to S3
resource "aws_s3_object" "sales_transform" {
  bucket = aws_s3_bucket.glue_scripts.id
  key    = "jobs/sales_transform.py"
  source = "${path.module}/../../src/glue/jobs/sales_transform.py"
  etag   = filemd5("${path.module}/../../src/glue/jobs/sales_transform.py")
}

resource "aws_s3_object" "inventory_transform" {
  bucket = aws_s3_bucket.glue_scripts.id
  key    = "jobs/inventory_transform.py"
  source = "${path.module}/../../src/glue/jobs/inventory_transform.py"
  etag   = filemd5("${path.module}/../../src/glue/jobs/inventory_transform.py")
}

# Block all public access on every bucket
resource "aws_s3_bucket_public_access_block" "raw"        { bucket = aws_s3_bucket.raw.id;        block_public_acls = true; block_public_policy = true; ignore_public_acls = true; restrict_public_buckets = true }
resource "aws_s3_bucket_public_access_block" "processed"  { bucket = aws_s3_bucket.processed.id;  block_public_acls = true; block_public_policy = true; ignore_public_acls = true; restrict_public_buckets = true }
resource "aws_s3_bucket_public_access_block" "quarantine" { bucket = aws_s3_bucket.quarantine.id; block_public_acls = true; block_public_policy = true; ignore_public_acls = true; restrict_public_buckets = true }

# S3 event notification → Lambda trigger
resource "aws_s3_bucket_notification" "raw_trigger" {
  bucket = aws_s3_bucket.raw.id
  lambda_function {
    lambda_function_arn = aws_lambda_function.etl_trigger.arn
    events              = ["s3:ObjectCreated:Put", "s3:ObjectCreated:CompleteMultipartUpload"]
    filter_prefix       = "raw/"
    filter_suffix       = ".json"
  }
  depends_on = [aws_lambda_permission.s3_invoke]
}
