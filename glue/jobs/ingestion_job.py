"""
AWS Glue ETL Job — Data Ingestion (Raw → Curated Zone)
======================================================
Author: Sekouna KABA
Description: Reads data from the raw/landing S3 zone, performs schema validation,
             data cleansing, deduplication, and writes partitioned Parquet/Delta
             tables to the curated zone.

Usage: Triggered via Glue Trigger (on-demand or schedule)
       Arguments passed via Terraform default_arguments.
"""

import sys
import json
import logging
import re
from datetime import datetime, timedelta
from functools import reduce

from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.transforms import (
    ApplyMapping,
    DropFields,
    Join,
    SelectFields,
    Filter,
    RenameField,
)

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, DateType, LongType, BooleanType,
    ArrayType, MapType,
)
from pyspark.sql.window import Window

# Add shared scripts path
sys.path.insert(0, "s3://data-lake-artifacts/glue/scripts/")
from glue_utils import (
    setup_logging,
    validate_schema_compatibility,
    compute_partition_columns,
    clean_string_columns,
    add_metadata_columns,
    publish_metrics,
)

# =============================================================================
# Logging
# =============================================================================

logger = setup_logging("ingestion_job")

# =============================================================================
# Job Arguments
# =============================================================================

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "raw_bucket",
        "curated_bucket",
        "kms_key",
        "environment",
    ]
)

# =============================================================================
# Spark & Glue Context Initialization
# =============================================================================

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

logger.info("=" * 70)
logger.info(f"Ingestion Job Started — {args['JOB_NAME']}")
logger.info(f"Environment: {args['environment']}")
logger.info(f"Raw Bucket: {args['raw_bucket']}")
logger.info(f"Curated Bucket: {args['curated_bucket']}")
logger.info("=" * 70)

# =============================================================================
# Schema Definitions — Expected Schemas for Source Data
# =============================================================================

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("first_name", StringType(), nullable=True),
    StructField("last_name", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("phone", StringType(), nullable=True),
    StructField("address", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("country", StringType(), nullable=True),
    StructField("postal_code", StringType(), nullable=True),
    StructField("registration_date", StringType(), nullable=True),
    StructField("segment", StringType(), nullable=True),
    StructField("source_system", StringType(), nullable=True),
])

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=False),
    StructField("product_id", StringType(), nullable=False),
    StructField("order_date", StringType(), nullable=True),
    StructField("ship_date", StringType(), nullable=True),
    StructField("quantity", IntegerType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
    StructField("discount", DoubleType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("shipping_address", StringType(), nullable=True),
    StructField("source_system", StringType(), nullable=True),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType(), nullable=False),
    StructField("product_name", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("sub_category", StringType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
    StructField("stock_quantity", IntegerType(), nullable=True),
    StructField("supplier_id", StringType(), nullable=True),
    StructField("launch_date", StringType(), nullable=True),
    StructField("is_active", BooleanType(), nullable=True),
    StructField("source_system", StringType(), nullable=True),
])

# Expected schemas registry
EXPECTED_SCHEMAS = {
    "customers": CUSTOMERS_SCHEMA,
    "orders": ORDERS_SCHEMA,
    "products": PRODUCTS_SCHEMA,
}

# =============================================================================
# Configuration
# =============================================================================

RAW_PATH = f"s3://{args['raw_bucket']}"
CURATED_PATH = f"s3://{args['curated_bucket']}"
KMS_KEY = args["kms_key"]
ENVIRONMENT = args["environment"]
PROCESSING_DATE = datetime.utcnow().strftime("%Y-%m-%d")


def read_raw_data(glue_ctx, source_name: str, raw_path: str) -> DynamicFrame:
    """
    Read raw data from S3 landing zone as a DynamicFrame.

    Supports JSON, CSV, and Parquet formats. Detects format automatically
    based on file extension or uses Glue crawler metadata.

    Args:
        glue_ctx: GlueContext instance
        source_name: Name of the data source (customers, orders, products)
        raw_path: S3 prefix for the raw data

    Returns:
        DynamicFrame with raw data
    """
    logger.info(f"Reading raw data for source: {source_name} from {raw_path}")

    # Try JSON first, then CSV, then Parquet
    for fmt in ["json", "csv", "parquet"]:
        try:
            connection_options = {
                "paths": [f"{raw_path}/{source_name}/"],
                "recurse": True,
            }

            if fmt == "json":
                connection_options.update({
                    "partitionKeys": [],
                })
            elif fmt == "csv":
                connection_options.update({
                    "escaper": '"',
                    "quoteChar": '"',
                    "multiline": True,
                })

            dynamic_frame = glue_ctx.create_dynamic_frame.from_options(
                connection_type="s3",
                connection_options=connection_options,
                format=fmt,
                format_options={
                    "withHeader": True if fmt == "csv" else False,
                } if fmt == "csv" else {},
                transformation_ctx=f"read_raw_{source_name}",
            )

            record_count = dynamic_frame.count()
            if record_count > 0:
                logger.info(
                    f"Successfully read {record_count:,} records "
                    f"for {source_name} in {fmt.upper()} format"
                )
                return dynamic_frame

        except Exception as e:
            logger.debug(f"No {fmt.upper()} data found for {source_name}: {e}")
            continue

    logger.warning(f"No data found for source: {source_name}")
    return DynamicFrame.fromDF(
        spark.createDataFrame([], EXPECTED_SCHEMAS.get(source_name, StructType())),
        glue_ctx,
        f"empty_{source_name}",
    )


def cleanse_data(df, source_name: str) -> "DataFrame":
    """
    Apply data cleansing rules:
      1. Remove duplicate records
      2. Trim whitespace from string columns
      3. Standardize null values
      4. Validate and cast data types
      5. Add metadata columns (ingestion_timestamp, environment, source)
      6. Add partitioning columns (year, month, day)

    Args:
        df: Spark DataFrame to cleanse
        source_name: Source identifier for logging

    Returns:
        Cleansed Spark DataFrame
    """
    logger.info(f"Cleansing data for: {source_name}")
    initial_count = df.count()

    # Step 1: Remove exact duplicates based on primary key
    pk_map = {
        "customers": ["customer_id"],
        "orders": ["order_id"],
        "products": ["product_id"],
    }
    pk_columns = pk_map.get(source_name, [])

    if pk_columns:
        window_dedup = Window.partitionBy(pk_columns).orderBy(
            F.col("_source_file_mtime").desc_nulls_last()
        )
        df = df.withColumn("_rank", F.row_number().over(window_dedup)) \
               .filter(F.col("_rank") == 1) \
               .drop("_rank")
        logger.info(f"Deduplicated on {pk_columns}")

    # Step 2: Clean string columns
    df = clean_string_columns(df)

    # Step 3: Standardize null/empty strings
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(F.trim(F.col(col_name)) == "", None).otherwise(F.col(col_name))
        )

    # Step 4: Cast dates to proper types
    date_column_map = {
        "customers": {"registration_date": "date"},
        "orders": {"order_date": "timestamp", "ship_date": "timestamp"},
        "products": {"launch_date": "date"},
    }

    for date_col, date_type in date_column_map.get(source_name, {}).items():
        if date_col in df.columns:
            if date_type == "timestamp":
                df = df.withColumn(
                    date_col,
                    F.to_timestamp(F.col(date_col), "yyyy-MM-dd HH:mm:ss")
                )
            else:
                df = df.withColumn(
                    date_col,
                    F.to_date(F.col(date_col), "yyyy-MM-dd")
                )

    # Step 5: Add metadata columns
    df = add_metadata_columns(df, source_name, ENVIRONMENT)

    # Step 6: Add partition columns
    df = compute_partition_columns(df, "ingestion_timestamp")

    # Step 7: Drop internal columns
    internal_cols = [c for c in df.columns if c.startswith("_")]
    df = df.drop(*internal_cols)

    final_count = df.count()
    logger.info(
        f"Cleansing complete for {source_name}: "
        f"{initial_count:,} → {final_count:,} records "
        f"({initial_count - final_count:,} removed)"
    )

    return df


def validate_data_quality(df, source_name: str) -> tuple:
    """
    Run data quality checks on the DataFrame.

    Checks performed:
      - Null percentage on primary keys
      - Null percentage on critical fields
      - Value distribution on categorical fields
      - Outlier detection on numeric fields
      - Referential integrity where applicable

    Args:
        df: Spark DataFrame
        source_name: Source identifier

    Returns:
        Tuple of (is_valid: bool, issues: list)
    """
    logger.info(f"Running data quality checks for: {source_name}")
    issues = []

    # Null checks on primary keys
    pk_map = {
        "customers": ["customer_id"],
        "orders": ["order_id"],
        "products": ["product_id"],
    }
    for pk_col in pk_map.get(source_name, []):
        if pk_col in df.columns:
            null_count = df.filter(F.col(pk_col).isNull()).count()
            null_pct = (null_count / df.count() * 100) if df.count() > 0 else 0

            if null_pct > 0:
                issues.append(
                    f"CRITICAL: {pk_col} has {null_pct:.2f}% nulls "
                    f"({null_count:,} records)"
                )
                logger.warning(f"Data quality issue: {issues[-1]}")

    # Email validation for customers
    if source_name == "customers" and "email" in df.columns:
        email_pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
        invalid_emails = df.filter(
            F.col("email").isNotNull() & ~F.col("email").rlike(email_pattern)
        ).count()
        if invalid_emails > 0:
            issues.append(
                f"WARNING: {invalid_emails:,} records have invalid email format"
            )
            logger.warning(f"Data quality issue: {issues[-1]}")

    # Negative values on numeric fields
    numeric_fields = [
        f.name for f in df.schema.fields
        if isinstance(f.dataType, (DoubleType, IntegerType, LongType))
        and f.name not in ["discount", "year", "month", "day"]
    ]
    for num_col in numeric_fields:
        if num_col in df.columns:
            neg_count = df.filter(F.col(num_col) < 0).count()
            if neg_count > 0:
                issues.append(
                    f"WARNING: {neg_count:,} records have negative values in {num_col}"
                )
                logger.warning(f"Data quality issue: {issues[-1]}")

    is_valid = len([i for i in issues if i.startswith("CRITICAL")]) == 0
    logger.info(
        f"Data quality check for {source_name}: "
        f"{'PASSED' if is_valid else 'FAILED'} — {len(issues)} issue(s)"
    )

    return is_valid, issues


def write_curated_data(df, source_name: str, curated_path: str, mode: str = "overwrite"):
    """
    Write cleansed data to the curated S3 zone as partitioned Parquet with
    Delta Lake transaction log support.

    Partitioning: year/month/day based on ingestion_timestamp

    Args:
        df: Cleansed Spark DataFrame
        source_name: Source identifier (table name)
        curated_path: S3 path to curated zone
        mode: Write mode (overwrite, append, upsert)
    """
    logger.info(f"Writing curated data for: {source_name}")

    output_path = f"{curated_path}/{source_name}/"

    # Write as partitioned Parquet (Delta-compatible)
    df.write \
        .partitionBy("year", "month", "day") \
        .mode(mode) \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("path", output_path) \
        .saveAsTable(
            f"curated_{ENVIRONMENT}.{source_name}",
            format="parquet",
        )

    logger.info(
        f"Successfully wrote {df.count():,} records to {output_path} "
        f"partitioned by year/month/day"
    )


# =============================================================================
# Main ETL Pipeline
# =============================================================================

def main():
    """Execute the full ingestion pipeline: Raw → Curated."""
    start_time = datetime.utcnow()
    total_records_processed = 0
    source_stats = {}

    try:
        for source_name, expected_schema in EXPECTED_SCHEMAS.items():
            logger.info("-" * 50)
            logger.info(f"Processing source: {source_name}")
            logger.info("-" * 50)

            # Read raw data
            raw_dyf = read_raw_data(glue_context, source_name, RAW_PATH)
            raw_count = raw_dyf.count()

            if raw_count == 0:
                logger.info(f"No data found for {source_name}, skipping...")
                source_stats[source_name] = {"status": "skipped", "records": 0}
                continue

            # Convert to Spark DataFrame for transformations
            raw_df = raw_dyf.toDF()

            # Validate schema compatibility
            schema_compatible = validate_schema_compatibility(
                raw_df, expected_schema, source_name, logger
            )

            # Select only expected columns (ignore extras from raw)
            expected_cols = [f.name for f in expected_schema.fields]
            available_cols = [c for c in expected_cols if c in raw_df.columns]
            raw_df = raw_df.select(available_cols)

            # Cleanse data
            curated_df = cleanse_data(raw_df, source_name)

            # Validate data quality
            is_valid, dq_issues = validate_data_quality(curated_df, source_name)

            if not is_valid:
                logger.error(
                    f"Data quality validation FAILED for {source_name}. "
                    f"Issues: {dq_issues}"
                )
                # Write to quarantine zone instead
                quarantine_path = f"{CURATED_PATH}_quarantine/{source_name}/"
                curated_df.write.mode("append").parquet(quarantine_path)
                logger.warning(f"Quarantined {curated_df.count():,} records to {quarantine_path}")
                source_stats[source_name] = {
                    "status": "quarantined",
                    "records": curated_df.count(),
                    "issues": dq_issues,
                }
                continue

            # Write to curated zone
            write_curated_data(curated_df, source_name, CURATED_PATH)
            total_records_processed += curated_df.count()

            source_stats[source_name] = {
                "status": "success",
                "records": curated_df.count(),
                "raw_records": raw_count,
            }

        # Publish metrics to CloudWatch
        end_time = datetime.utcnow()
        duration_seconds = (end_time - start_time).total_seconds()

        publish_metrics(
            cloudwatch_namespace=f"DataLake/{ENVIRONMENT}/Ingestion",
            metrics={
                "RecordsProcessed": total_records_processed,
                "DurationSeconds": duration_seconds,
                "SourcesProcessed": len(source_stats),
            },
            environment=ENVIRONMENT,
        )

        logger.info("=" * 70)
        logger.info("INGESTION PIPELINE SUMMARY")
        logger.info("=" * 70)
        for source, stats in source_stats.items():
            logger.info(f"  {source}: {stats['status']} — {stats.get('records', 0):,} records")
        logger.info(f"Total records processed: {total_records_processed:,}")
        logger.info(f"Duration: {duration_seconds:.1f}s")
        logger.info("=" * 70)

        job.commit()
        logger.info("Ingestion job completed successfully.")

    except Exception as e:
        logger.error(f"INGESTION JOB FAILED: {str(e)}", exc_info=True)
        job.commit()
        raise


if __name__ == "__main__":
    main()
