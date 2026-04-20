# =============================================================================
# Data Lake Architecture — Terraform Variables
# Author: Sekouna KABA
# =============================================================================

# -----------------------------------------------------------------------------
# Project Configuration
# -----------------------------------------------------------------------------

variable "project_name" {
  description = "Project name used for resource naming and tagging"
  type        = string
  default     = "datalake"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,38}$", var.project_name))
    error_message = "Project name must be 3-40 characters, lowercase alphanumeric with hyphens, starting with a letter."
  }
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be one of: dev, staging, prod."
  }
}

variable "region" {
  description = "AWS region for resource deployment"
  type        = string
  default     = "eu-west-1"

  validation {
    condition     = contains(["eu-west-1", "eu-west-3", "us-east-1", "us-west-2"], var.region)
    error_message = "Region must be one of: eu-west-1, eu-west-3, us-east-1, us-west-2."
  }
}

variable "owner" {
  description = "Owner of the resources for tagging"
  type        = string
  default     = "Sekouna KABA"
}

# -----------------------------------------------------------------------------
# S3 Lifecycle
# -----------------------------------------------------------------------------

variable "raw_lifecycle_ia_days" {
  description = "Number of days before transitioning raw data to Standard-IA"
  type        = number
  default     = 30
}

variable "raw_lifecycle_glacier_days" {
  description = "Number of days before transitioning raw data to Glacier"
  type        = number
  default     = 180
}

variable "raw_bucket_size_threshold_gb" {
  description = "Alarm threshold in GB for raw bucket size"
  type        = number
  default     = 500
}

# -----------------------------------------------------------------------------
# Glue Configuration
# -----------------------------------------------------------------------------

variable "glue_version" {
  description = "AWS Glue version"
  type        = string
  default     = "4.0"
}

variable "glue_workers" {
  description = "Number of workers for Glue jobs"
  type        = number
  default     = 5

  validation {
    condition     = var.glue_workers >= 2 && var.glue_workers <= 100
    error_message = "Glue workers must be between 2 and 100."
  }
}

variable "glue_worker_type" {
  description = "Worker type for Glue jobs (Standard, G.1X, G.2X, G.025X)"
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["Standard", "G.1X", "G.2X", "G.025X"], var.glue_worker_type)
    error_message = "Worker type must be one of: Standard, G.1X, G.2X, G.025X."
  }
}

variable "glue_job_timeout" {
  description = "Maximum execution time for Glue jobs in minutes"
  type        = number
  default     = 120
}

variable "glue_dpu_hour_threshold" {
  description = "Threshold for DPU hour alarm"
  type        = number
  default     = 50
}

variable "crawler_schedule" {
  description = "Cron schedule for the raw zone crawler (empty = on-demand)"
  type        = string
  default     = "cron(0 6 * * ? *)"
}

# -----------------------------------------------------------------------------
# Monitoring & Alerts
# -----------------------------------------------------------------------------

variable "cloudwatch_log_retention" {
  description = "CloudWatch log retention in days"
  type        = number
  default     = 30
}

variable "alert_email" {
  description = "Email address for alert notifications"
  type        = string
  default     = "alert@example.com"
}

# -----------------------------------------------------------------------------
# Networking (for future VPC integration)
# -----------------------------------------------------------------------------

variable "vpc_id" {
  description = "VPC ID for Glue jobs (optional, for VPC-embedded jobs)"
  type        = string
  default     = ""
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs for Glue jobs"
  type        = list(string)
  default     = []
}

# -----------------------------------------------------------------------------
# Tags
# -----------------------------------------------------------------------------

variable "extra_tags" {
  description = "Additional tags to apply to all resources"
  type        = map(string)
  default     = {}
}
