# =============================================================================
# Data Lake Architecture — Terraform Outputs
# Author: Sekouna KABA
# =============================================================================

# -----------------------------------------------------------------------------
# S3 Bucket Outputs
# -----------------------------------------------------------------------------

output "raw_bucket_name" {
  description = "Name of the raw/landing zone S3 bucket"
  value       = aws_s3_bucket.raw.bucket
}

output "raw_bucket_arn" {
  description = "ARN of the raw/landing zone S3 bucket"
  value       = aws_s3_bucket.raw.arn
}

output "curated_bucket_name" {
  description = "Name of the curated zone S3 bucket"
  value       = aws_s3_bucket.curated.bucket
}

output "curated_bucket_arn" {
  description = "ARN of the curated zone S3 bucket"
  value       = aws_s3_bucket.curated.arn
}

output "analytics_bucket_name" {
  description = "Name of the analytics zone S3 bucket"
  value       = aws_s3_bucket.analytics.bucket
}

output "analytics_bucket_arn" {
  description = "ARN of the analytics zone S3 bucket"
  value       = aws_s3_bucket.analytics.arn
}

output "artifacts_bucket_name" {
  description = "Name of the Glue artifacts S3 bucket"
  value       = aws_s3_bucket.artifacts.bucket
}

output "athena_results_bucket_name" {
  description = "Name of the Athena query results S3 bucket"
  value       = aws_s3_bucket.athena_results.bucket
}

# -----------------------------------------------------------------------------
# KMS Outputs
# -----------------------------------------------------------------------------

output "kms_key_arn" {
  description = "ARN of the KMS encryption key"
  value       = aws_kms_key.data_lake_key.arn
}

output "kms_key_alias" {
  description = "Alias of the KMS encryption key"
  value       = aws_kms_alias.data_lake_key_alias.name
}

output "kms_key_id" {
  description = "ID of the KMS encryption key"
  value       = aws_kms_key.data_lake_key.key_id
}

# -----------------------------------------------------------------------------
# Glue Outputs
# -----------------------------------------------------------------------------

output "glue_raw_database_name" {
  description = "Name of the Glue raw zone database"
  value       = aws_glue_catalog_database.raw_db.name
}

output "glue_curated_database_name" {
  description = "Name of the Glue curated zone database"
  value       = aws_glue_catalog_database.curated_db.name
}

output "glue_analytics_database_name" {
  description = "Name of the Glue analytics zone database"
  value       = aws_glue_catalog_database.analytics_db.name
}

output "glue_ingestion_job_name" {
  description = "Name of the Glue ingestion ETL job"
  value       = aws_glue_job.ingestion_job.name
}

output "glue_transformation_job_name" {
  description = "Name of the Glue transformation ETL job"
  value       = aws_glue_job.transformation_job.name
}

output "glue_workflow_name" {
  description = "Name of the Glue ETL workflow"
  value       = aws_glue_workflow.main_workflow.name
}

output "glue_raw_crawler_name" {
  description = "Name of the Glue raw zone crawler"
  value       = aws_glue_crawler.raw_crawler.name
}

output "glue_role_arn" {
  description = "ARN of the Glue IAM role"
  value       = aws_iam_role.glue_role.arn
}

# -----------------------------------------------------------------------------
# Athena Outputs
# -----------------------------------------------------------------------------

output "athena_workgroup_name" {
  description = "Name of the Athena workgroup"
  value       = aws_athena_workgroup.data_lake.name
}

output "athena_output_location" {
  description = "S3 output location for Athena query results"
  value       = "s3://${aws_s3_bucket.athena_results.bucket}/query-results/"
}

# -----------------------------------------------------------------------------
# Monitoring Outputs
# -----------------------------------------------------------------------------

output "cloudwatch_dashboard_name" {
  description = "Name of the CloudWatch dashboard"
  value       = aws_cloudwatch_dashboard.data_lake.dashboard_name
}

output "sns_alerts_topic_arn" {
  description = "ARN of the SNS alerts topic"
  value       = aws_sns_topic.alerts.arn
}

output "cloudwatch_log_group_ingestion" {
  description = "Name of the Glue ingestion job log group"
  value       = aws_cloudwatch_log_group.glue_ingestion.name
}

output "cloudwatch_log_group_transformation" {
  description = "Name of the Glue transformation job log group"
  value       = aws_cloudwatch_log_group.glue_transformation.name
}

# -----------------------------------------------------------------------------
# Convenience Composite Output
# -----------------------------------------------------------------------------

output "data_lake_summary" {
  description = "Summary of all data lake resources"
  value = {
    project     = var.project_name
    environment = var.environment
    region      = var.region
    s3_buckets = {
      raw       = "s3://${aws_s3_bucket.raw.bucket}/"
      curated   = "s3://${aws_s3_bucket.curated.bucket}/"
      analytics = "s3://${aws_s3_bucket.analytics.bucket}/"
      artifacts = "s3://${aws_s3_bucket.artifacts.bucket}/"
    }
    glue_databases = {
      raw       = aws_glue_catalog_database.raw_db.name
      curated   = aws_glue_catalog_database.curated_db.name
      analytics = aws_glue_catalog_database.analytics_db.name
    }
    athena_workgroup = aws_athena_workgroup.data_lake.name
    kms_key_arn      = aws_kms_key.data_lake_key.arn
    dashboard        = "https://${var.region}.console.aws.amazon.com/cloudwatch/home?region=${var.region}#dashboards:name=${aws_cloudwatch_dashboard.data_lake.dashboard_name}"
  }
}
