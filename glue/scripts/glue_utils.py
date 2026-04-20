"""
AWS Glue Shared Utilities
=========================
Author: Sekouna KABA
Description: Common utility functions for Glue ETL jobs including logging,
             schema validation, data cleaning, partitioning, and CloudWatch
             metrics publishing.
"""

import logging
import json
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, NumericType,
    TimestampType, DateType, BooleanType,
)

# Try importing boto3 for CloudWatch metrics (available in Glue environment)
try:
    import boto3
    CLOUDWATCH_AVAILABLE = True
except ImportError:
    CLOUDWATCH_AVAILABLE = False


# =============================================================================
# Logging
# =============================================================================

def setup_logging(job_name: str) -> logging.Logger:
    """
    Configure structured logging for Glue jobs.

    Args:
        job_name: Name of the Glue job for logger identification

    Returns:
        Configured logger instance
    """
    logger = logging.getLogger(job_name)
    logger.setLevel(logging.INFO)

    # Console handler
    handler = logging.StreamHandler()
    handler.setLevel(logging.INFO)

    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)

    if not logger.handlers:
        logger.addHandler(handler)

    return logger


# =============================================================================
# Schema Validation
# =============================================================================

def validate_schema_compatibility(
    df: DataFrame,
    expected_schema: StructType,
    source_name: str,
    logger: logging.Logger,
) -> bool:
    """
    Validate that the DataFrame schema is compatible with the expected schema.

    Checks:
      - All expected required fields are present
      - Data types are compatible (or can be cast)
      - Logs warnings for extra columns

    Args:
        df: Input DataFrame
        expected_schema: Expected schema definition
        source_name: Source name for logging
        logger: Logger instance

    Returns:
        True if schema is compatible, False otherwise
    """
    logger.info(f"Validating schema for {source_name}")
    is_compatible = True

    actual_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_fields = {f.name: f.dataType for f in expected_schema.fields}

    # Check for missing required fields
    for field_name, field_type in expected_fields.items():
        field_nullable = expected_schema[field_name].nullable

        if field_name not in actual_fields:
            if not field_nullable:
                logger.error(
                    f"Schema validation FAILED: Required field '{field_name}' "
                    f"is missing from {source_name}"
                )
                is_compatible = False
            else:
                logger.warning(
                    f"Optional field '{field_name}' missing from {source_name}"
                )

    # Check for type mismatches
    TYPE_COMPATIBILITY = {
        "StringType": ["StringType"],
        "IntegerType": ["IntegerType", "LongType", "ShortType"],
        "LongType": ["LongType", "IntegerType"],
        "DoubleType": ["DoubleType", "FloatType", "DecimalType"],
        "FloatType": ["FloatType", "DoubleType", "DecimalType"],
        "TimestampType": ["TimestampType", "DateType", "StringType"],
        "DateType": ["DateType", "TimestampType", "StringType"],
        "BooleanType": ["BooleanType", "StringType"],
    }

    for field_name, actual_type in actual_fields.items():
        if field_name in expected_fields:
            expected_type = expected_fields[field_name]
            expected_type_name = expected_type.__class__.__name__
            actual_type_name = actual_type.__class__.__name__

            compatible_types = TYPE_COMPATIBILITY.get(expected_type_name, [expected_type_name])

            if actual_type_name not in compatible_types:
                logger.warning(
                    f"Type mismatch for '{field_name}' in {source_name}: "
                    f"expected {expected_type_name}, got {actual_type_name}. "
                    f"Will attempt automatic cast."
                )

    # Check for extra columns
    extra_columns = set(actual_fields.keys()) - set(expected_fields.keys())
    if extra_columns:
        logger.info(
            f"Extra columns found in {source_name} (will be ignored): "
            f"{sorted(extra_columns)}"
        )

    status = "COMPATIBLE" if is_compatible else "INCOMPATIBLE"
    logger.info(f"Schema validation for {source_name}: {status}")

    return is_compatible


# =============================================================================
# Data Cleaning
# =============================================================================

def clean_string_columns(df: DataFrame) -> DataFrame:
    """
    Clean all string columns in the DataFrame:
      - Trim leading/trailing whitespace
      - Normalize multiple spaces to single space
      - Convert to lowercase where appropriate (preserves proper nouns)

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with cleaned string columns
    """
    string_cols = [
        f.name for f in df.schema.fields
        if isinstance(f.dataType, StringType)
    ]

    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.trim(
                F.regexp_replace(F.col(col_name), r"\s+", " ")
            )
        )

    return df


def normalize_column_names(df: DataFrame) -> DataFrame:
    """
    Normalize DataFrame column names:
      - Convert to lowercase
      - Replace spaces and special characters with underscores
      - Remove leading/trailing underscores

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with normalized column names
    """
    for col_name in df.columns:
        new_name = (
            col_name.strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
            .replace(".", "_")
            .replace("/", "_")
            .strip("_")
        )
        if new_name != col_name:
            df = df.withColumnRenamed(col_name, new_name)

    return df


def remove_null_primary_keys(df: DataFrame, pk_columns: List[str]) -> DataFrame:
    """
    Remove rows where primary key columns are null.

    Args:
        df: Input DataFrame
        pk_columns: List of primary key column names

    Returns:
        DataFrame with null PK rows removed
    """
    conditions = [F.col(pk).isNotNull() for pk in pk_columns]
    return df.filter(reduce(lambda a, b: a & b, conditions))


from functools import reduce


# =============================================================================
# Metadata & Partitioning
# =============================================================================

def add_metadata_columns(
    df: DataFrame,
    source_name: str,
    environment: str,
) -> DataFrame:
    """
    Add standard metadata columns to the DataFrame:
      - ingestion_timestamp: When the record was processed
      - source_name: Origin of the data
      - environment: Deployment environment
      - processing_version: Version of the processing pipeline

    Args:
        df: Input DataFrame
        source_name: Source identifier
        environment: Environment name

    Returns:
        DataFrame with metadata columns
    """
    return df.withColumn(
        "ingestion_timestamp", F.current_timestamp()
    ).withColumn(
        "source_name", F.lit(source_name)
    ).withColumn(
        "environment", F.lit(environment)
    ).withColumn(
        "processing_version", F.lit("1.0.0")
    )


def compute_partition_columns(df: DataFrame, timestamp_col: str = "ingestion_timestamp") -> DataFrame:
    """
    Compute year, month, and day partition columns from a timestamp column.

    Args:
        df: Input DataFrame
        timestamp_col: Name of the timestamp column to partition by

    Returns:
        DataFrame with year, month, day columns
    """
    return df \
        .withColumn("year", F.year(F.col(timestamp_col))) \
        .withColumn("month", F.month(F.col(timestamp_col))) \
        .withColumn("day", F.dayofmonth(F.col(timestamp_col)))


# =============================================================================
# Data Quality
# =============================================================================

def compute_null_profile(df: DataFrame) -> Dict[str, float]:
    """
    Compute null percentage for each column in the DataFrame.

    Args:
        df: Input DataFrame

    Returns:
        Dictionary mapping column name to null percentage
    """
    total = df.count()
    if total == 0:
        return {col: 0.0 for col in df.columns}

    return {
        col: df.filter(F.col(col).isNull()).count() / total * 100
        for col in df.columns
    }


def compute_duplicate_rate(df: DataFrame, key_columns: List[str]) -> float:
    """
    Compute the duplicate rate based on key columns.

    Args:
        df: Input DataFrame
        key_columns: Columns to check for duplicates

    Returns:
        Duplicate percentage (0-100)
    """
    total = df.count()
    if total == 0:
        return 0.0

    distinct = df.select(key_columns).distinct().count()
    return (total - distinct) / total * 100


# =============================================================================
# CloudWatch Metrics
# =============================================================================

def publish_metrics(
    cloudwatch_namespace: str,
    metrics: Dict[str, float],
    environment: str = "dev",
    dimensions: Optional[List[Dict[str, str]]] = None,
) -> bool:
    """
    Publish custom metrics to CloudWatch.

    Args:
        cloudwatch_namespace: CloudWatch namespace
        metrics: Dictionary of metric name to value
        environment: Environment dimension value
        dimensions: Additional dimensions

    Returns:
        True if metrics were published, False otherwise
    """
    if not CLOUDWATCH_AVAILABLE:
        return False

    try:
        cloudwatch = boto3.client("cloudwatch")

        base_dimensions = [{"Name": "Environment", "Value": environment}]
        if dimensions:
            base_dimensions.extend(dimensions)

        metric_data = []
        for metric_name, value in metrics.items():
            metric_data.append({
                "MetricName": metric_name,
                "Value": value,
                "Unit": "None",
                "Dimensions": base_dimensions,
                "Timestamp": datetime.utcnow(),
            })

        # CloudWatch put_metric_data accepts up to 20 metrics per call
        for i in range(0, len(metric_data), 20):
            batch = metric_data[i:i + 20]
            cloudwatch.put_metric_data(
                Namespace=cloudwatch_namespace,
                MetricData=batch,
            )

        return True

    except Exception as e:
        logging.getLogger("glue_utils").error(
            f"Failed to publish CloudWatch metrics: {e}"
        )
        return False


# =============================================================================
# S3 Utilities
# =============================================================================

def get_s3_key_parts(s3_path: str) -> Dict[str, str]:
    """
    Parse an S3 path into components.

    Args:
        s3_path: S3 path (s3://bucket/prefix/file)

    Returns:
        Dictionary with bucket, prefix, and filename
    """
    path = s3_path.replace("s3://", "")
    parts = path.split("/", 1)
    return {
        "bucket": parts[0],
        "prefix": parts[1] if len(parts) > 1 else "",
        "filename": parts[-1].split("/")[-1] if "/" in path else parts[-1] if parts else "",
    }
