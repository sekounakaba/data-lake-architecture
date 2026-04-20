-- =============================================================================
-- Mart Model: fct_orders_enriched
-- Author: Sekouna KABA
-- Description: Enriched fact table joining orders with customer and product
--              dimensions. This is the central fact table for revenue and
--              order analytics, providing a denormalized view optimized for
--              dashboard queries.
-- =============================================================================

{{ config(
    materialized = 'incremental',
    incremental_strategy = 'append',
    partition_by = ['order_year', 'order_month'],
    tags = ['marts', 'fact', 'orders', 'revenue', 'daily']
) }}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

-- ===========================================================================
-- Incremental Filter: Only process new data since last run
-- ===========================================================================
filtered_orders AS (
    SELECT *
    FROM orders
    {% if is_incremental() %}
    WHERE ingestion_timestamp > (
        SELECT COALESCE(MAX(ingestion_timestamp), TIMESTAMP '1970-01-01')
        FROM {{ this }}
    )
    {% endif %}
),

-- ===========================================================================
-- Join: Orders with Customer dimensions
-- ===========================================================================
orders_enriched AS (
    SELECT
        -- Keys
        o.order_id,
        o.customer_id,
        o.product_id,
        o.source_system,

        -- Order details
        o.order_date,
        o.order_date_date,
        o.order_year,
        o.order_month,
        o.order_day,
        o.order_day_of_week,
        o.order_week_of_year,
        o.ship_date,

        -- Order metrics
        o.quantity,
        o.unit_price,
        o.discount,
        o.gross_amount,
        o.total_amount,
        o.net_amount,
        o.order_status,
        o.status_category,
        o.shipping_address,
        o.fulfillment_days,
        o.fulfillment_tier,
        o.revenue_tier,

        -- Customer attributes (denormalized)
        c.first_name,
        c.last_name,
        c.email,
        c.email_domain,
        c.city AS customer_city,
        c.country_iso AS customer_country,
        c.segment AS customer_segment,

        -- Priority flag: High-value order from premium customer
        CASE
            WHEN o.revenue_tier = 'high_value'
                AND c.segment = 'premium'
                THEN TRUE
            ELSE FALSE
        END AS is_priority_order,

        -- Geographic region mapping
        CASE
            WHEN c.country_iso IN ('FR', 'DE', 'IT', 'ES', 'PT', 'NL', 'BE') THEN 'Western Europe'
            WHEN c.country_iso IN ('PL', 'CZ', 'HU', 'RO', 'BG') THEN 'Eastern Europe'
            WHEN c.country_iso IN ('US', 'CA', 'MX') THEN 'North America'
            WHEN c.country_iso IN ('BR', 'AR', 'CL') THEN 'South America'
            WHEN c.country_iso IN ('JP', 'KR', 'CN', 'IN') THEN 'Asia Pacific'
            WHEN c.country_iso IN ('MA', 'TN', 'DZ', 'SN', 'CI') THEN 'Africa'
            ELSE 'Other'
        END AS geographic_region,

        -- Lineage
        o.ingestion_timestamp,
        o.environment

    FROM filtered_orders o
    LEFT JOIN customers c ON o.customer_id = c.customer_id
)

SELECT * FROM orders_enriched
