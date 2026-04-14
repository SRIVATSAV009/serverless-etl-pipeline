# ── CloudWatch Monitoring ────────────────────────────────────────────────────

# SNS topic for alerts
resource "aws_sns_topic" "pipeline_alerts" {
  name = "${local.name_prefix}-pipeline-alerts"
}

resource "aws_sns_topic_subscription" "email_alert" {
  topic_arn = aws_sns_topic.pipeline_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ── Lambda Alarms ────────────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${local.name_prefix}-lambda-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 300  # 5 minutes — MTTD target
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Lambda ETL trigger has errors — pipeline may be stalled"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  ok_actions          = [aws_sns_topic.pipeline_alerts.arn]

  dimensions = {
    FunctionName = aws_lambda_function.etl_trigger.function_name
  }
}

resource "aws_cloudwatch_metric_alarm" "lambda_duration" {
  alarm_name          = "${local.name_prefix}-lambda-duration-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "Duration"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "p99"
  threshold           = 240000  # 240 seconds — 80% of 300s timeout
  alarm_description   = "Lambda p99 duration approaching timeout"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]

  dimensions = {
    FunctionName = aws_lambda_function.etl_trigger.function_name
  }
}

# ── Glue Job Alarms ──────────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "glue_failures" {
  alarm_name          = "${local.name_prefix}-glue-job-failures"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Glue job has failed tasks"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
}

# ── Custom Metric Alarms (from Lambda code) ───────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "files_quarantined" {
  alarm_name          = "${local.name_prefix}-files-quarantined"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "FilesQuarantined"
  namespace           = "ETLPipeline/${var.environment}"
  period              = 300
  statistic           = "Sum"
  threshold           = 5  # alert if more than 5 files quarantined in 5 min
  alarm_description   = "High quarantine rate — possible upstream schema change"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
}

# ── CloudWatch Dashboard ─────────────────────────────────────────────────────

resource "aws_cloudwatch_dashboard" "pipeline" {
  dashboard_name = "${local.name_prefix}-pipeline"
  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric", x = 0, y = 0, width = 8, height = 6,
        properties = {
          title  = "Lambda Invocations & Errors"
          period = 300
          stat   = "Sum"
          metrics = [
            ["AWS/Lambda", "Invocations",    "FunctionName", aws_lambda_function.etl_trigger.function_name],
            ["AWS/Lambda", "Errors",         "FunctionName", aws_lambda_function.etl_trigger.function_name],
            ["AWS/Lambda", "Throttles",      "FunctionName", aws_lambda_function.etl_trigger.function_name],
          ]
        }
      },
      {
        type = "metric", x = 8, y = 0, width = 8, height = 6,
        properties = {
          title  = "Lambda Duration (ms)"
          period = 60
          stat   = "p99"
          metrics = [
            ["AWS/Lambda", "Duration", "FunctionName", aws_lambda_function.etl_trigger.function_name]
          ]
        }
      },
      {
        type = "metric", x = 16, y = 0, width = 8, height = 6,
        properties = {
          title  = "Pipeline Custom Metrics"
          period = 300
          stat   = "Sum"
          metrics = [
            ["ETLPipeline/${var.environment}", "FilesProcessed"],
            ["ETLPipeline/${var.environment}", "FilesQuarantined"],
            ["ETLPipeline/${var.environment}", "FilesErrored"],
          ]
        }
      },
    ]
  })
}
