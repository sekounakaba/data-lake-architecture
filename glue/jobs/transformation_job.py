"""
AWS Glue ETL Job — Data Transformation (Curated → Analytics Zone)
=================================================================
Author: Sekouna KABA
Description: Reads cleansed data from the curated zone, applies business logic
             transformations (aggregations, enrichment, denormalization),
             and writes optimized analytics tables to the analytics zone.

Usage: Triggered via Glue Trigger after ingestion job succeeds.
       Part of the main ETL workflow.
"""

import sys
import logging
from datetime import datetime

from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, DateType, LongType, DecimalType,
)
from pyspark.sql.window import Window

# Add shared scripts path
sys.path.insert(0, "s3://data-lake-artifacts/glue/scripts/")
from glue_utils import (
    setup_logging,
    compute_partition_columns,
    add_metadata_columns,
    publish_metrics,
)

# =============================================================================
# Logging
# =============================================================================

logger = setup_logging("transformation_job")

# =============================================================================
# Job Arguments
# =============================================================================

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "curated_bucket",
        "analytics_bucket",
        "kms_key",
        "environment",
    ]
)

# =============================================================================
# Spark & Glue Context
# =============================================================================

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# Configure Spark for optimized analytics workloads
spark.conf.set("spark.sql.shuffle.partitions", "auto")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
spark.conf.set("spark.sql.parquet.writeLegacyFormat", "false")

CURATED_PATH = f"s3://{args['curated_bucket']}"
ANALYTICS_PATH = f"s3://{args['analytics_bucket']}"
ENVIRONMENT = args["environment"]

logger.info("=" * 70)
logger.info(f"Transformation Job Started — {args['JOB_NAME']}")
logger.info(f"Environment: {args['environment']}")
logger.info(f"Curated Path: {CURATED_PATH}")
logger.info(f"Analytics Path: {ANALYTICS_PATH}")
logger.info("=" * 70)


# =============================================================================
# Read Functions
# =============================================================================

def read_curated_table(table_name: str):
    """Read a curated zone table as a Spark DataFrame."""
    logger.info(f"Reading curated table: {table_name}")
    path = f"{CURATED_PATH}/{table_name}/"

    try:
        df = spark.read.parquet(path)
        count = df.count()
        logger.info(f"Read {count:,} records from {table_name}")
        return df
    except Exception as e:
        logger.error(f"Failed to read {table_name}: {e}")
        return None


# =============================================================================
# Transformation: Fact Orders Enriched
# =============================================================================

def build_fct_orders_enriched(orders_df, customers_df, products_df):
    """
    Build the enriched fact orders table by joining orders with customer
    and product dimensions, adding derived metrics:

    - Total amount (quantity * unit_price - discount)
    - Profit margin estimation
    - Order fulfillment duration (ship_date - order_date)
    - Customer lifetime value segment
    - Order priority flag
    """
    logger.info("Building fct_orders_enriched...")

    # Join orders with customers
    orders_joined = orders_df.alias("o") \
        .join(
            customers_df.alias("c"),
            F.col("o.customer_id") == F.col("c.customer_id"),
            how="left",
        ) \
        .join(
            products_df.alias("p"),
            F.col("o.product_id") == F.col("p.product_id"),
            how="left",
        )

    # Build enriched fact table
    fact_orders = orders_joined.select(
        # Keys
        F.col("o.order_id").alias("order_id"),
        F.col("o.customer_id").alias("customer_id"),
        F.col("o.product_id").alias("product_id"),
        F.coalesce(F.col("o.source_system"), F.lit("unknown")).alias("source_system"),

        # Order details
        F.col("o.order_date").alias("order_date"),
        F.col("o.ship_date").alias("ship_date"),
        F.col("o.status").alias("order_status"),
        F.col("o.quantity").alias("quantity"),
        F.col("o.unit_price").alias("unit_price"),
        F.coalesce(F.col("o.discount"), F.lit(0.0)).alias("discount"),

        # Derived financial metrics
        (
            F.col("o.quantity") * F.col("o.unit_price")
            - F.coalesce(F.col("o.discount"), F.lit(0.0))
        ).alias("total_amount"),

        (
            F.col("o.quantity") * F.col("o.unit_price")
            * (1 - F.coalesce(F.col("o.discount"), F.lit(0.0))
               / F.col("o.unit_price"))
        ).alias("net_amount"),

        # Time-based metrics
        F.datediff(
            F.coalesce(F.col("o.ship_date"), F.current_timestamp()),
            F.col("o.order_date")
        ).alias("fulfillment_days"),

        F.when(
            F.col("o.ship_date").isNotNull(),
            F.when(
                F.datediff(F.col("o.ship_date"), F.col("o.order_date")) <= 3,
                F.lit("fast")
            ).when(
                F.datediff(F.col("o.ship_date"), F.col("o.order_date")) <= 7,
                F.lit("normal")
            ).otherwise(F.lit("slow"))
        ).otherwise(F.lit("pending")).alias("fulfillment_category"),

        # Customer attributes (denormalized for analytics)
        F.col("c.segment").alias("customer_segment"),
        F.col("c.city").alias("customer_city"),
        F.col("c.country").alias("customer_country"),
        F.col("c.first_name").alias("customer_first_name"),
        F.col("c.last_name").alias("customer_last_name"),

        # Product attributes (denormalized)
        F.col("p.product_name").alias("product_name"),
        F.col("p.category").alias("product_category"),
        F.col("p.sub_category").alias("product_sub_category"),

        # Revenue categorization
        F.when(
            F.col("o.quantity") * F.col("o.unit_price") >= 1000,
            F.lit("high_value")
        ).when(
            F.col("o.quantity") * F.col("o.unit_price") >= 100,
            F.lit("medium_value")
        ).otherwise(F.lit("low_value")).alias("revenue_tier"),

        # Priority flag
        F.when(
            (F.col("o.quantity") * F.col("o.unit_price") >= 500)
            & (F.col("c.segment") == "premium"),
            F.lit(True)
        ).otherwise(F.lit(False)).alias("is_priority_order"),
    )

    # Add metadata and partitioning
    fact_orders = add_metadata_columns(fact_orders, "fct_orders_enriched", ENVIRONMENT)
    fact_orders = compute_partition_columns(fact_orders, "ingestion_timestamp")

    # Add year/month from order_date for business partitioning
    fact_orders = fact_orders.withColumn("order_year", F.year("order_date")) \
        .withColumn("order_month", F.month("order_date"))

    logger.info(f"fct_orders_enriched: {fact_orders.count():,} records")
    return fact_orders


# =============================================================================
# Transformation: Dim Customers Enriched
# =============================================================================

def build_dim_customers(customers_df, orders_df):
    """
    Build enriched customer dimension with:

    - Order count, total spend, average order value
    - First and last order dates
    - Customer tenure (days since first order)
    - Lifetime value segment
    - RFM (Recency, Frequency, Monetary) scores
    - Churn risk indicator
    """
    logger.info("Building dim_customers...")

    # Aggregate order metrics per customer
    order_agg = orders_df.groupBy("customer_id").agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct(F.col("order_id")).alias("order_frequency"),
        F.sum(
            F.col("quantity") * F.col("unit_price")
            - F.coalesce(F.col("discount"), F.lit(0.0))
        ).alias("total_revenue"),
        F.avg(
            F.col("quantity") * F.col("unit_price")
        ).alias("avg_order_value"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.sum("quantity").alias("total_items_ordered"),
        F.countDistinct("product_id").alias("unique_products_purchased"),
        F.sum(
            F.when(F.col("status") == "returned", 1).otherwise(0)
        ).alias("total_returns"),
    )

    # RFM Scoring
    # Recency: days since last order (lower is better)
    rfm_recency = order_agg.withColumn(
        "recency_days",
        F.datediff(F.current_timestamp(), F.col("last_order_date"))
    )

    # Assign RFM scores (1-5 quintiles)
    window_recency = Window.orderBy(F.col("recency_days").desc())
    window_frequency = Window.orderBy(F.col("order_frequency"))
    window_monetary = Window.orderBy(F.col("total_revenue"))

    rfm_scored = rfm_recency \
        .withColumn("r_score", F.ntile(5).over(window_recency)) \
        .withColumn("f_score", F.ntile(5).over(window_frequency)) \
        .withColumn("m_score", F.ntile(5).over(window_monetary)) \
        .withColumn(
            "rfm_composite",
            F.concat(
                F.col("r_score").cast("string"),
                F.lit("-"),
                F.col("f_score").cast("string"),
                F.lit("-"),
                F.col("m_score").cast("string"),
            )
        )

    # Join with customer base
    dim_customers = customers_df.alias("c") \
        .join(rfm_scored.alias("r"), F.col("c.customer_id") == F.col("r.customer_id"), "left") \
        .select(
            # Customer details
            F.col("c.customer_id").alias("customer_id"),
            F.col("c.first_name").alias("first_name"),
            F.col("c.last_name").alias("last_name"),
            F.col("c.email").alias("email"),
            F.col("c.phone").alias("phone"),
            F.col("c.address").alias("address"),
            F.col("c.city").alias("city"),
            F.col("c.country").alias("country"),
            F.col("c.postal_code").alias("postal_code"),
            F.col("c.registration_date").alias("registration_date"),
            F.col("c.segment").alias("original_segment"),
            F.col("c.source_system").alias("source_system"),

            # Order metrics
            F.coalesce(F.col("r.total_orders"), F.lit(0)).alias("total_orders"),
            F.coalesce(F.col("r.total_revenue"), F.lit(0.0)).alias("total_revenue"),
            F.coalesce(F.col("r.avg_order_value"), F.lit(0.0)).alias("avg_order_value"),
            F.coalesce(F.col("r.total_items_ordered"), F.lit(0)).alias("total_items_ordered"),
            F.coalesce(F.col("r.unique_products_purchased"), F.lit(0)).alias("unique_products"),
            F.coalesce(F.col("r.total_returns"), F.lit(0)).alias("total_returns"),

            # Date metrics
            F.col("r.first_order_date").alias("first_order_date"),
            F.col("r.last_order_date").alias("last_order_date"),

            # Tenure
            F.when(
                F.col("r.first_order_date").isNotNull(),
                F.datediff(F.current_timestamp(), F.col("r.first_order_date"))
            ).otherwise(
                F.datediff(F.current_timestamp(), F.col("c.registration_date"))
            ).alias("customer_tenure_days"),

            # RFM Scores
            F.col("r.r_score").alias("recency_score"),
            F.col("r.f_score").alias("frequency_score"),
            F.col("r.m_score").alias("monetary_score"),
            F.col("r.rfm_composite").alias("rfm_segment"),
            F.col("r.recency_days").alias("days_since_last_order"),

            # Lifetime value segment
            F.when(
                F.col("r.total_revenue") >= 10000, F.lit("vip")
            ).when(
                F.col("r.total_revenue") >= 5000, F.lit("high")
            ).when(
                F.col("r.total_revenue") >= 1000, F.lit("medium")
            ).when(
                F.col("r.total_revenue") > 0, F.lit("low")
            ).otherwise(F.lit("prospect")).alias("ltv_segment"),

            # Churn risk
            F.when(
                F.col("r.recency_days") > 180, F.lit("high")
            ).when(
                F.col("r.recency_days") > 90, F.lit("medium")
            ).when(
                F.col("r.recency_days").isNull(), F.lit("new")
            ).otherwise(F.lit("low")).alias("churn_risk"),

            # Return rate
            F.when(
                F.col("r.total_orders") > 0,
                F.col("r.total_returns") / F.col("r.total_orders") * 100
            ).otherwise(F.lit(0.0)).alias("return_rate_pct"),
        )

    # Add metadata and partitioning
    dim_customers = add_metadata_columns(dim_customers, "dim_customers", ENVIRONMENT)
    dim_customers = compute_partition_columns(dim_customers, "ingestion_timestamp")

    logger.info(f"dim_customers: {dim_customers.count():,} records")
    return dim_customers


# =============================================================================
# Transformation: Aggregated Metrics
# =============================================================================

def build_daily_revenue_summary(fact_orders_df):
    """
    Build daily revenue aggregation for dashboarding.

    Aggregates:
      - Total revenue, order count, average order value per day
      - By country, category, segment
    """
    logger.info("Building daily_revenue_summary...")

    daily_revenue = fact_orders_df.groupBy(
        F.col("order_date").cast("date").alias("report_date"),
        "customer_country",
        "product_category",
        "customer_segment",
    ).agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("total_amount").alias("total_revenue"),
        F.sum("net_amount").alias("net_revenue"),
        F.avg("total_amount").alias("avg_order_value"),
        F.sum("quantity").alias("total_items"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.sum(
            F.when(F.col("is_priority_order"), 1).otherwise(0)
        ).alias("priority_orders"),
    )

    daily_revenue = add_metadata_columns(daily_revenue, "daily_revenue_summary", ENVIRONMENT)
    daily_revenue = compute_partition_columns(daily_revenue, "ingestion_timestamp")
    daily_revenue = daily_revenue.withColumn("report_year", F.year("report_date")) \
        .withColumn("report_month", F.month("report_date"))

    logger.info(f"daily_revenue_summary: {daily_revenue.count():,} records")
    return daily_revenue


# =============================================================================
# Write Functions
# =============================================================================

def write_analytics_table(df, table_name: str, partition_cols: list = None):
    """
    Write DataFrame to analytics zone with optimized Parquet format.

    Args:
        df: Spark DataFrame to write
        table_name: Target table name
        partition_cols: List of partition columns
    """
    logger.info(f"Writing analytics table: {table_name}")
    output_path = f"{ANALYTICS_PATH}/{table_name}/"

    if partition_cols is None:
        partition_cols = ["year", "month", "day"]

    writer = df.write \
        .partitionBy(partition_cols) \
        .mode("overwrite") \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("writeLegacyFormat", "false")

    writer.save(output_path)

    # Register in Glue catalog
    df.createOrReplaceTempView(table_name)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS analytics_{ENVIRONMENT}.{table_name}
        USING PARQUET
        PARTITIONED BY ({', '.join(partition_cols)})
        LOCATION '{output_path}'
    """)

    # Repair partitions
    spark.sql(f"MSCK REPAIR TABLE analytics_{ENVIRONMENT}.{table_name}")

    logger.info(f"Successfully wrote {table_name} to {output_path}")


# =============================================================================
# Main Pipeline
# =============================================================================

def main():
    """Execute the full transformation pipeline: Curated → Analytics."""
    start_time = datetime.utcnow()
    table_stats = {}

    try:
        # Read curated data
        customers_df = read_curated_table("customers")
        orders_df = read_curated_table("orders")
        products_df = read_curated_table("products")

        # Validate inputs
        if orders_df is None or customers_df is None:
            logger.error("Required curated tables not found. Aborting.")
            job.commit()
            raise RuntimeError("Missing required curated data")

        # Build analytics tables
        logger.info("=" * 50)
        logger.info("BUILDING ANALYTICS LAYER")
        logger.info("=" * 50)

        # Fact table
        fact_orders = build_fct_orders_enriched(orders_df, customers_df, products_df)
        write_analytics_table(fact_orders, "fct_orders_enriched",
                              ["order_year", "order_month", "year", "month", "day"])
        table_stats["fct_orders_enriched"] = fact_orders.count()
        fact_orders.unpersist()

        # Dimension table
        dim_customers = build_dim_customers(customers_df, orders_df)
        write_analytics_table(dim_customers, "dim_customers")
        table_stats["dim_customers"] = dim_customers.count()
        dim_customers.unpersist()

        # Daily revenue summary
        daily_revenue = build_daily_revenue_summary(fact_orders)
        write_analytics_table(daily_revenue, "daily_revenue_summary",
                              ["report_year", "report_month", "year", "month", "day"])
        table_stats["daily_revenue_summary"] = daily_revenue.count()
        daily_revenue.unpersist()

        # Publish metrics
        end_time = datetime.utcnow()
        duration = (end_time - start_time).total_seconds()

        publish_metrics(
            cloudwatch_namespace=f"DataLake/{ENVIRONMENT}/Transformation",
            metrics={
                "DurationSeconds": duration,
                "TablesProduced": len(table_stats),
            },
            environment=ENVIRONMENT,
        )

        logger.info("=" * 70)
        logger.info("TRANSFORMATION PIPELINE SUMMARY")
        logger.info("=" * 70)
        for table, count in table_stats.items():
            logger.info(f"  {table}: {count:,} records")
        logger.info(f"Duration: {duration:.1f}s")
        logger.info("=" * 70)

        job.commit()
        logger.info("Transformation job completed successfully.")

    except Exception as e:
        logger.error(f"TRANSFORMATION JOB FAILED: {str(e)}", exc_info=True)
        job.commit()
        raise


if __name__ == "__main__":
    main()
