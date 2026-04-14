# ── AWS Glue Jobs ────────────────────────────────────────────────────────────

resource "aws_glue_job" "sales_transform" {
  name         = "${local.name_prefix}-sales-transform"
  description  = "Transforms raw sales JSON to Parquet in Snowflake-ready format"
  role_arn     = aws_iam_role.glue_role.arn
  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 5
  timeout      = 60  # minutes

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.glue_scripts.bucket}/jobs/sales_transform.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.glue_scripts.bucket}/spark-logs/"
    "--processed_bucket"                 = aws_s3_bucket.processed.bucket
    "--environment"                      = var.environment
    "--TempDir"                          = "s3://${aws_s3_bucket.glue_scripts.bucket}/temp/"
  }

  execution_property { max_concurrent_runs = 10 }

  tags = { Name = "${local.name_prefix}-sales-transform" }
}

resource "aws_glue_job" "inventory_transform" {
  name         = "${local.name_prefix}-inventory-transform"
  description  = "Transforms raw inventory JSON to Parquet"
  role_arn     = aws_iam_role.glue_role.arn
  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 3
  timeout      = 30

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.glue_scripts.bucket}/jobs/inventory_transform.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--processed_bucket"                 = aws_s3_bucket.processed.bucket
    "--environment"                      = var.environment
    "--TempDir"                          = "s3://${aws_s3_bucket.glue_scripts.bucket}/temp/"
  }

  execution_property { max_concurrent_runs = 5 }
}
