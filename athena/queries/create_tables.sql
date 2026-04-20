-- =============================================================================
-- Data Lake Architecture — Athena Table Creation Queries
-- Author: Sekouna KABA
-- Description: DDL statements for creating external tables in the multi-zone
--              data lake with partitioning, SerDe configurations, and
--              compression settings optimized for Athena query performance.
-- =============================================================================

-- *****************************************************************************
-- RAW ZONE DATABASE
-- *****************************************************************************

CREATE DATABASE IF NOT EXISTS datalake_raw_dev
    WITH DBPROPERTIES (
        'creator' = 'terraform',
        'description' = 'Raw landing zone - unprocessed source data',
        'zone' = 'raw'
    );

-- Raw events (JSON format)
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_raw_dev.raw_events (
    event_id          STRING,
    event_type        STRING,
    event_timestamp   TIMESTAMP,
    source_system     STRING,
    payload           STRING,
    user_id           STRING,
    session_id        STRING,
    ip_address        STRING,
    user_agent        STRING,
    geo_country       STRING,
    geo_city          STRING,
    device_type       STRING,
    attributes        MAP<STRING, STRING>
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES (
    'ignore.malformed.json' = 'true',
    'dots.in.keys' = 'true'
)
STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
    OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-raw/events/'
TBLPROPERTIES (
    'classification' = 'json',
    'compressionType' = 'gzip',
    'parquet.compression' = 'GZIP',
    'skip.header.line.count' = '0'
);

-- Raw CSV orders landing
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_raw_dev.raw_orders_csv (
    order_id          STRING,
    customer_id       STRING,
    product_id        STRING,
    order_date        STRING,
    ship_date         STRING,
    quantity          INT,
    unit_price        DECIMAL(10, 2),
    discount          DECIMAL(5, 2),
    status            STRING,
    shipping_address  STRING,
    source_system     STRING
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES (
    'field.delim' = ',',
    'skip.header.line.count' = '1',
    'quoteChar' = '"',
    'escapeChar' = '\\'
)
STORED AS TEXTFILE
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-raw/orders/'
TBLPROPERTIES (
    'classification' = 'csv',
    'skip.header.line.count' = '1'
);

-- Raw customer data (JSON)
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_raw_dev.raw_customers (
    customer_id         STRING,
    first_name          STRING,
    last_name           STRING,
    email               STRING,
    phone               STRING,
    address             STRING,
    city                STRING,
    country             STRING,
    postal_code         STRING,
    registration_date   STRING,
    segment             STRING,
    source_system       STRING
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES (
    'ignore.malformed.json' = 'true'
)
STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
    OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-raw/customers/'
TBLPROPERTIES (
    'classification' = 'json'
);

-- *****************************************************************************
-- CURATED ZONE DATABASE
-- *****************************************************************************

CREATE DATABASE IF NOT EXISTS datalake_curated_dev
    WITH DBPROPERTIES (
        'creator' = 'terraform',
        'description' = 'Curated zone - cleansed, validated, partitioned Parquet',
        'zone' = 'curated'
    );

-- Curated customers (Parquet, partitioned by ingestion date)
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_curated_dev.customers (
    customer_id          STRING,
    first_name           STRING,
    last_name            STRING,
    email                STRING,
    phone                STRING,
    address              STRING,
    city                 STRING,
    country              STRING,
    postal_code          STRING,
    registration_date    DATE,
    segment              STRING,
    source_system        STRING,
    ingestion_timestamp  TIMESTAMP,
    source_name          STRING,
    environment          STRING,
    processing_version   STRING
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-curated/customers/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY',
    'write.compression' = 'SNAPPY'
);

-- Curated orders
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_curated_dev.orders (
    order_id             STRING,
    customer_id          STRING,
    product_id           STRING,
    order_date           TIMESTAMP,
    ship_date            TIMESTAMP,
    quantity             INT,
    unit_price           DECIMAL(12, 2),
    discount             DECIMAL(8, 2),
    status               STRING,
    shipping_address     STRING,
    source_system        STRING,
    ingestion_timestamp  TIMESTAMP,
    source_name          STRING,
    environment          STRING,
    processing_version   STRING
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-curated/orders/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- Curated products
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_curated_dev.products (
    product_id           STRING,
    product_name         STRING,
    category             STRING,
    sub_category         STRING,
    unit_price           DECIMAL(12, 2),
    stock_quantity       INT,
    supplier_id          STRING,
    launch_date          DATE,
    is_active            BOOLEAN,
    source_system        STRING,
    ingestion_timestamp  TIMESTAMP,
    source_name          STRING,
    environment          STRING,
    processing_version   STRING
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-curated/products/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- *****************************************************************************
-- ANALYTICS ZONE DATABASE
-- *****************************************************************************

CREATE DATABASE IF NOT EXISTS datalake_analytics_dev
    WITH DBPROPERTIES (
        'creator' = 'terraform',
        'description' = 'Analytics zone - business-ready fact and dimension tables',
        'zone' = 'analytics'
    );

-- Fact Orders Enriched
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_analytics_dev.fct_orders_enriched (
    order_id                STRING,
    customer_id             STRING,
    product_id              STRING,
    source_system           STRING,
    order_date              TIMESTAMP,
    ship_date               TIMESTAMP,
    order_status            STRING,
    quantity                INT,
    unit_price              DECIMAL(12, 2),
    discount                DECIMAL(8, 2),
    total_amount            DECIMAL(14, 2),
    net_amount              DECIMAL(14, 2),
    fulfillment_days        INT,
    fulfillment_category    STRING,
    customer_segment        STRING,
    customer_city           STRING,
    customer_country        STRING,
    customer_first_name     STRING,
    customer_last_name      STRING,
    product_name            STRING,
    product_category        STRING,
    product_sub_category    STRING,
    revenue_tier            STRING,
    is_priority_order       BOOLEAN,
    ingestion_timestamp     TIMESTAMP,
    source_name             STRING,
    environment             STRING,
    processing_version      STRING
)
PARTITIONED BY (
    order_year INT,
    order_month INT,
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-analytics/fct_orders_enriched/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- Dimension Customers
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_analytics_dev.dim_customers (
    customer_id                  STRING,
    first_name                   STRING,
    last_name                    STRING,
    email                        STRING,
    phone                        STRING,
    address                      STRING,
    city                         STRING,
    country                      STRING,
    postal_code                  STRING,
    registration_date            DATE,
    original_segment             STRING,
    source_system                STRING,
    total_orders                 INT,
    total_revenue                DECIMAL(14, 2),
    avg_order_value              DECIMAL(14, 2),
    total_items_ordered          INT,
    unique_products              INT,
    total_returns                INT,
    first_order_date             TIMESTAMP,
    last_order_date              TIMESTAMP,
    customer_tenure_days         INT,
    recency_score                INT,
    frequency_score              INT,
    monetary_score               INT,
    rfm_segment                  STRING,
    days_since_last_order        INT,
    ltv_segment                  STRING,
    churn_risk                   STRING,
    return_rate_pct              DECIMAL(5, 2),
    ingestion_timestamp          TIMESTAMP,
    source_name                  STRING,
    environment                  STRING,
    processing_version           STRING
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-analytics/dim_customers/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- Daily Revenue Summary
CREATE EXTERNAL TABLE IF NOT EXISTS datalake_analytics_dev.daily_revenue_summary (
    report_date               DATE,
    customer_country          STRING,
    product_category          STRING,
    customer_segment          STRING,
    order_count               BIGINT,
    total_revenue             DECIMAL(16, 2),
    net_revenue               DECIMAL(16, 2),
    avg_order_value           DECIMAL(14, 2),
    total_items               BIGINT,
    unique_customers          BIGINT,
    priority_orders           BIGINT,
    ingestion_timestamp       TIMESTAMP,
    source_name               STRING,
    environment               STRING,
    processing_version        STRING
)
PARTITIONED BY (
    report_year INT,
    report_month INT,
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://datalake-dev-XXXXXXXXXXXX-analytics/daily_revenue_summary/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- *****************************************************************************
-- VIEWS — Common Business Views
-- *****************************************************************************

-- Revenue by product category (monthly)
CREATE OR REPLACE VIEW datalake_analytics_dev.v_revenue_by_category AS
SELECT
    order_year,
    order_month,
    product_category,
    COUNT(DISTINCT order_id)        AS order_count,
    COUNT(DISTINCT customer_id)     AS unique_customers,
    SUM(total_amount)               AS gross_revenue,
    SUM(net_amount)                 AS net_revenue,
    AVG(total_amount)               AS avg_order_value,
    SUM(quantity)                   AS total_units_sold
FROM datalake_analytics_dev.fct_orders_enriched
WHERE order_status != 'cancelled'
GROUP BY order_year, order_month, product_category
ORDER BY order_year DESC, order_month DESC, gross_revenue DESC;

-- Top customers by revenue
CREATE OR REPLACE VIEW datalake_analytics_dev.v_top_customers AS
SELECT
    customer_id,
    customer_first_name,
    customer_last_name,
    customer_country,
    customer_segment,
    total_orders,
    total_revenue,
    avg_order_value,
    ltv_segment,
    churn_risk,
    days_since_last_order
FROM datalake_analytics_dev.dim_customers
ORDER BY total_revenue DESC;

-- Order fulfillment analysis
CREATE OR REPLACE VIEW datalake_analytics_dev.v_fulfillment_analysis AS
SELECT
    order_year,
    order_month,
    fulfillment_category,
    COUNT(*)                        AS order_count,
    AVG(fulfillment_days)           AS avg_fulfillment_days,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY fulfillment_days)
                                    AS median_fulfillment_days,
    SUM(CASE WHEN fulfillment_days > 7 THEN 1 ELSE 0 END) AS late_shipments,
    SUM(CASE WHEN fulfillment_category = 'fast' THEN 1 ELSE 0 END) * 100.0
        / COUNT(*)                   AS fast_fulfillment_pct
FROM datalake_analytics_dev.fct_orders_enriched
WHERE fulfillment_days IS NOT NULL
GROUP BY order_year, order_month, fulfillment_category
ORDER BY order_year DESC, order_month DESC;
