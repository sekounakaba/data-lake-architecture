# =============================================================================
# Data Lake Architecture — Terraform Infrastructure
# Author: Sekouna KABA
# Description: Multi-zone data lake on AWS with governance and automation
# =============================================================================

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.30"
    }
  }

  backend "s3" {
    bucket         = "data-lake-terraform-state"
    key            = "data-lake-architecture/terraform.tfstate"
    region         = "eu-west-1"
    encrypt        = true
    dynamodb_table = "terraform-locks"
  }
}

# -----------------------------------------------------------------------------
# Provider Configuration
# -----------------------------------------------------------------------------

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "Terraform"
      Owner       = var.owner
    }
  }
}

# -----------------------------------------------------------------------------
# KMS Encryption Key
# -----------------------------------------------------------------------------

resource "aws_kms_key" "data_lake_key" {
  description             = "KMS key for Data Lake encryption - ${var.project_name} ${var.environment}"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  policy                  = data.aws_iam_policy_document.kms_policy.json

  tags = {
    Name = "${var.project_name}-data-lake-key-${var.environment}"
  }
}

resource "aws_kms_alias" "data_lake_key_alias" {
  name          = "alias/${var.project_name}-data-lake-key"
  target_key_id = aws_kms_key.data_lake_key.key_id
}

data "aws_iam_policy_document" "kms_policy" {
  # Allow the root account full access
  statement {
    sid       = "EnableRootAccount"
    actions   = ["kms:*"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }
  }

  # Allow Glue service to use the key
  statement {
    sid = "AllowGlueService"

    actions = [
      "kms:Encrypt",
      "kms:Decrypt",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
      "kms:DescribeKey",
    ]

    resources = ["*"]

    principals {
      type = "Service"
      identifiers = [
        "glue.amazonaws.com",
        "athena.amazonaws.com",
      ]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }

  # Allow CloudWatch Logs to encrypt
  statement {
    sid = "AllowCloudWatchLogs"

    actions = [
      "kms:Encrypt",
      "kms:Decrypt",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
    ]

    resources = ["*"]

    principals {
      type        = "Service"
      identifiers = ["logs.${var.region}.amazonaws.com"]
    }
  }
}

data "aws_caller_identity" "current" {}

# -----------------------------------------------------------------------------
# S3 Buckets — Multi-Zone Data Lake
# -----------------------------------------------------------------------------

locals {
  bucket_suffix = "${var.project_name}-${var.environment}-${data.aws_caller_identity.current.account_id}"
}

# Raw / Landing Zone
resource "aws_s3_bucket" "raw" {
  bucket = "${local.bucket_suffix}-raw"

  tags = {
    Zone = "raw"
    Name = "${var.project_name}-raw-${var.environment}"
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data_lake_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket = aws_s3_bucket.raw.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "transition-to-ia"
    status = "Enabled"

    filter { prefix = "" }

    transition {
      days          = var.raw_lifecycle_ia_days
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = var.raw_lifecycle_glacier_days
      storage_class = "GLACIER"
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

# Curated Zone
resource "aws_s3_bucket" "curated" {
  bucket = "${local.bucket_suffix}-curated"

  tags = {
    Zone = "curated"
    Name = "${var.project_name}-curated-${var.environment}"
  }
}

resource "aws_s3_bucket_versioning" "curated" {
  bucket = aws_s3_bucket.curated.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "curated" {
  bucket = aws_s3_bucket.curated.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data_lake_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "curated" {
  bucket = aws_s3_bucket.curated.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Analytics Zone
resource "aws_s3_bucket" "analytics" {
  bucket = "${local.bucket_suffix}-analytics"

  tags = {
    Zone = "analytics"
    Name = "${var.project_name}-analytics-${var.environment}"
  }
}

resource "aws_s3_bucket_versioning" "analytics" {
  bucket = aws_s3_bucket.analytics.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "analytics" {
  bucket = aws_s3_bucket.analytics.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data_lake_key.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "analytics" {
  bucket = aws_s3_bucket.analytics.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Glue Artifacts Bucket
resource "aws_s3_bucket" "artifacts" {
  bucket = "${local.bucket_suffix}-artifacts"

  tags = {
    Name = "${var.project_name}-artifacts-${var.environment}"
  }
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data_lake_key.arn
    }
    bucket_key_enabled = true
  }
}

# Athena Query Results Bucket
resource "aws_s3_bucket" "athena_results" {
  bucket = "${local.bucket_suffix}-athena-results"

  tags = {
    Name = "${var.project_name}-athena-results-${var.environment}"
  }
}

resource "aws_s3_bucket_public_access_block" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# -----------------------------------------------------------------------------
# IAM Roles & Policies
# -----------------------------------------------------------------------------

# Glue Service Role
resource "aws_iam_role" "glue_role" {
  name = "${var.project_name}-glue-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })

  tags = { Name = "${var.project_name}-glue-role" }
}

resource "aws_iam_role_policy" "glue_s3_access" {
  name = "${var.project_name}-glue-s3-access"
  role = aws_iam_role.glue_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "S3ReadWrite"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket",
          "s3:GetBucketLocation",
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*",
          aws_s3_bucket.curated.arn,
          "${aws_s3_bucket.curated.arn}/*",
          aws_s3_bucket.analytics.arn,
          "${aws_s3_bucket.analytics.arn}/*",
          aws_s3_bucket.artifacts.arn,
          "${aws_s3_bucket.artifacts.arn}/*",
        ]
      },
      {
        Sid    = "KMSDecrypt"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:Encrypt",
          "kms:GenerateDataKey*",
        ]
        Resource = [aws_kms_key.data_lake_key.arn]
      },
      {
        Sid    = "GlueCatalogAccess"
        Effect = "Allow"
        Action = [
          "glue:*",
        ]
        Resource = "*"
      },
      {
        Sid    = "CloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents",
          "logs:AssociateKmsKey",
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service_role" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Athena Workgroup IAM Role
resource "aws_iam_role" "athena_role" {
  name = "${var.project_name}-athena-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "athena.amazonaws.com"
        }
      }
    ]
  })

  tags = { Name = "${var.project_name}-athena-role" }
}

resource "aws_iam_role_policy" "athena_access" {
  name = "${var.project_name}-athena-access"
  role = aws_iam_role.athena_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AthenaS3Access"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket",
          "s3:GetBucketLocation",
          "s3:PutObject",
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*",
          aws_s3_bucket.curated.arn,
          "${aws_s3_bucket.curated.arn}/*",
          aws_s3_bucket.analytics.arn,
          "${aws_s3_bucket.analytics.arn}/*",
          aws_s3_bucket.athena_results.arn,
          "${aws_s3_bucket.athena_results.arn}/*",
        ]
      },
      {
        Sid    = "AthenaCatalogAccess"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartition",
          "glue:GetPartitions",
          "glue:BatchGetPartition",
        ]
        Resource = "*"
      },
      {
        Sid    = "AthenaKMSSccess"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey*",
        ]
        Resource = [aws_kms_key.data_lake_key.arn]
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# AWS Glue Resources
# -----------------------------------------------------------------------------

resource "aws_glue_catalog_database" "raw_db" {
  name        = "${var.project_name}_raw_${var.environment}"
  description = "Raw/Landing zone database for ${var.project_name}"

  create_table_default_permission {
    permissions = ["ALL"]

    principal {
      data_lake_principal_identifier = "IAM_ALLOWED_PRINCIPALS"
    }
  }
}

resource "aws_glue_catalog_database" "curated_db" {
  name        = "${var.project_name}_curated_${var.environment}"
  description = "Curated zone database for ${var.project_name}"

  create_table_default_permission {
    permissions = ["ALL"]

    principal {
      data_lake_principal_identifier = "IAM_ALLOWED_PRINCIPALS"
    }
  }
}

resource "aws_glue_catalog_database" "analytics_db" {
  name        = "${var.project_name}_analytics_${var.environment}"
  description = "Analytics zone database for ${var.project_name}"

  create_table_default_permission {
    permissions = ["ALL"]

    principal {
      data_lake_principal_identifier = "IAM_ALLOWED_PRINCIPALS"
    }
  }
}

# Glue Crawler — Raw Zone
resource "aws_glue_crawler" "raw_crawler" {
  name          = "${var.project_name}-raw-crawler-${var.environment}"
  database_name = aws_glue_catalog_database.raw_db.name
  role          = aws_iam_role.glue_role.arn

  s3_target {
    path = "s3://${aws_s3_bucket.raw.bucket}/"
  }

  classifiers = ["AWSGlueClassifier"]

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_EVERYTHING"
  }

  schedule = var.crawler_schedule != "" ? var.crawler_schedule : null

  tags = {
    Name = "${var.project_name}-raw-crawler"
  }
}

# Glue Job — Ingestion (raw → curated)
resource "aws_glue_job" "ingestion_job" {
  name              = "${var.project_name}-ingestion-job-${var.environment}"
  role_arn          = aws_iam_role.glue_role.arn
  glue_version      = "4.0"
  number_of_workers = var.glue_workers
  worker_type       = var.glue_worker_type

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.artifacts.bucket}/glue/jobs/ingestion_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                = "python"
    "--extra-jars"                  = "s3://${aws_s3_bucket.artifacts.bucket}/jars/delta-core_2.12-2.4.0.jar"
    "--datalake-formats"            = "delta"
    "--TempDir"                     = "s3://${aws_s3_bucket.artifacts.bucket}/temp/"
    "--enable-metrics"              = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--raw-bucket"                  = aws_s3_bucket.raw.bucket
    "--curated-bucket"              = aws_s3_bucket.curated.bucket
    "--kms-key"                     = aws_kms_key.data_lake_key.arn
    "--environment"                 = var.environment
  }

  execution_property {
    max_concurrent_runs = 1
  }

  max_retries = 2
  timeout     = var.glue_job_timeout

  tags = {
    Name = "${var.project_name}-ingestion-job"
  }
}

# Glue Job — Transformation (curated → analytics)
resource "aws_glue_job" "transformation_job" {
  name              = "${var.project_name}-transformation-job-${var.environment}"
  role_arn          = aws_iam_role.glue_role.arn
  glue_version      = "4.0"
  number_of_workers = var.glue_workers
  worker_type       = var.glue_worker_type

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.artifacts.bucket}/glue/jobs/transformation_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                = "python"
    "--extra-jars"                  = "s3://${aws_s3_bucket.artifacts.bucket}/jars/delta-core_2.12-2.4.0.jar"
    "--datalake-formats"            = "delta"
    "--TempDir"                     = "s3://${aws_s3_bucket.artifacts.bucket}/temp/"
    "--enable-metrics"              = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--curated-bucket"              = aws_s3_bucket.curated.bucket
    "--analytics-bucket"            = aws_s3_bucket.analytics.bucket
    "--kms-key"                     = aws_kms_key.data_lake_key.arn
    "--environment"                 = var.environment
  }

  execution_property {
    max_concurrent_runs = 1
  }

  max_retries = 2
  timeout     = var.glue_job_timeout

  tags = {
    Name = "${var.project_name}-transformation-job"
  }
}

# Glue Workflow
resource "aws_glue_workflow" "main_workflow" {
  name = "${var.project_name}-etl-workflow-${var.environment}"

  tags = {
    Name = "${var.project_name}-etl-workflow"
  }
}

resource "aws_glue_trigger" "ingestion_trigger" {
  name     = "${var.project_name}-ingestion-trigger"
  workflow = aws_glue_workflow.main_workflow.name
  type     = "ON_DEMAND"

  actions {
    job_name = aws_glue_job.ingestion_job.name
  }
}

resource "aws_glue_trigger" "transformation_trigger" {
  name     = "${var.project_name}-transformation-trigger"
  workflow = aws_glue_workflow.main_workflow.name
  type     = "CONDITIONAL"

  predicate {
    conditions {
      job_name  = aws_glue_job.ingestion_job.name
      state     = "SUCCEEDED"
    }
    logical    = "EQUALS"
  }

  actions {
    job_name = aws_glue_job.transformation_job.name
  }
}

# -----------------------------------------------------------------------------
# Athena Workgroup
# -----------------------------------------------------------------------------

resource "aws_athena_workgroup" "data_lake" {
  name = "${var.project_name}-workgroup-${var.environment}"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/query-results/"

      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.data_lake_key.arn
      }
    }

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
  }

  tags = {
    Name = "${var.project_name}-athena-workgroup"
  }
}

# -----------------------------------------------------------------------------
# CloudWatch Monitoring
# -----------------------------------------------------------------------------

# Log Groups for Glue Jobs
resource "aws_cloudwatch_log_group" "glue_ingestion" {
  name              = "/aws-glue/jobs/${var.project_name}-ingestion-job-${var.environment}"
  retention_in_days = var.cloudwatch_log_retention
  kms_key_id        = aws_kms_key.data_lake_key.arn

  tags = { Name = "${var.project_name}-glue-ingestion-logs" }
}

resource "aws_cloudwatch_log_group" "glue_transformation" {
  name              = "/aws-glue/jobs/${var.project_name}-transformation-job-${var.environment}"
  retention_in_days = var.cloudwatch_log_retention
  kms_key_id        = aws_kms_key.data_lake_key.arn

  tags = { Name = "${var.project_name}-glue-transformation-logs" }
}

# Metric: Glue Job DPU-Hours
resource "aws_cloudwatch_metric_alarm" "glue_dpu_limit" {
  alarm_name          = "${var.project_name}-glue-dpu-limit-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "DPUHours"
  namespace           = "AWS/Glue"
  period              = 3600
  statistic           = "Sum"
  threshold           = var.glue_dpu_hour_threshold
  alarm_description   = "Glue DPU hours approaching limit"
  datapoints_to_alarm = 1

  dimensions = {
    JobName = aws_glue_job.ingestion_job.name
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = { Name = "${var.project_name}-glue-dpu-alarm" }
}

# Metric: Glue Job Failure
resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  alarm_name          = "${var.project_name}-glue-job-failure-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.errorCount"
  namespace           = "AWS/Glue"
  period              = 300
  statistic           = "Maximum"
  threshold           = 0
  alarm_description   = "Glue job has encountered errors"
  datapoints_to_alarm = 1

  treat_missing_data = "notBreaching"

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = { Name = "${var.project_name}-glue-error-alarm" }
}

# Metric: S3 Bucket Size (Raw)
resource "aws_cloudwatch_metric_alarm" "raw_bucket_size" {
  alarm_name          = "${var.project_name}-raw-bucket-size-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "BucketSizeBytes"
  namespace           = "AWS/S3"
  period              = 86400
  statistic           = "Average"
  threshold           = var.raw_bucket_size_threshold_gb * 1073741824
  alarm_description   = "Raw zone bucket size exceeding threshold"

  dimensions = {
    BucketName = aws_s3_bucket.raw.bucket
    StorageType = "StandardStorage"
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = { Name = "${var.project_name}-raw-size-alarm" }
}

# SNS Topic for Alerts
resource "aws_sns_topic" "alerts" {
  name = "${var.project_name}-alerts-${var.environment}"
  tags = { Name = "${var.project_name}-alerts-topic" }
}

resource "aws_sns_topic_subscription" "alerts_email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# CloudWatch Dashboard
resource "aws_cloudwatch_dashboard" "data_lake" {
  dashboard_name = "${var.project_name}-${var.environment}"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          title = "Glue Job Metrics"
          view  = "timeSeries"
          stacked = false
          metrics = [
            ["AWS/Glue", "DPUHours", "JobName", aws_glue_job.ingestion_job.name],
            [".", ".", "JobName", aws_glue_job.transformation_job.name],
          ]
          region = var.region
          period = 3600
          stat   = "Sum"
        }
      },
      {
        type   = "metric"
        x      = 0
        y      = 6
        width  = 12
        height = 6
        properties = {
          title = "S3 Bucket Sizes"
          view  = "timeSeries"
          stacked = false
          metrics = [
            ["AWS/S3", "BucketSizeBytes", "BucketName", aws_s3_bucket.raw.bucket, "StorageType", "StandardStorage"],
            [".", ".", ".", aws_s3_bucket.curated.bucket, ".", "."],
            [".", ".", ".", aws_s3_bucket.analytics.bucket, ".", "."],
          ]
          region  = var.region
          period  = 86400
          stat    = "Average"
          yAxis = {
            left = {
              min = 0
              label = "Bytes"
            }
          }
        }
      },
      {
        type   = "log"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Glue Ingestion Logs"
          logGroupName = aws_cloudwatch_log_group.glue_ingestion.name
          region  = var.region
          view    = "table"
        }
      }
    ]
  })

  tags = { Name = "${var.project_name}-dashboard" }
}
