-- =============================================================================
-- Staging Model: stg_orders
-- Author: Sekouna KABA
-- Description: Cleansed and standardized order records from the curated zone.
--              Applies data quality rules, computes derived fields, and
--              produces a reliable orders staging view.
-- =============================================================================

{{ config(
    materialized = 'view',
    tags = ['staging', 'orders', 'daily']
) }}

WITH source_orders AS (
    SELECT *
    FROM {{ source('curated', 'orders') }}
),

-- ===========================================================================
-- Data Quality Filtering
-- ===========================================================================
filtered AS (
    SELECT
        order_id,
        customer_id,
        product_id,
        order_date,
        ship_date,
        quantity,
        unit_price,
        discount,
        status,
        shipping_address,
        source_system,
        ingestion_timestamp,
        environment
    FROM source_orders
    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND product_id IS NOT NULL
),

-- ===========================================================================
-- Cleansing & Standardization
-- ===========================================================================
cleansed AS (
    SELECT
        -- Keys
        TRIM(order_id)                                                      AS order_id,
        TRIM(customer_id)                                                   AS customer_id,
        TRIM(product_id)                                                    AS product_id,

        -- Dates
        order_date,
        ship_date,

        -- Dates as separate components (for partitioning optimization)
        DATE(order_date)                                                    AS order_date_date,
        EXTRACT(YEAR FROM order_date)                                       AS order_year,
        EXTRACT(MONTH FROM order_date)                                      AS order_month,
        EXTRACT(DAY FROM order_date)                                        AS order_day,
        EXTRACT(DOW FROM order_date)                                        AS order_day_of_week,
        EXTRACT(WEEK FROM order_date)                                       AS order_week_of_year,

        -- Quantities & Pricing
        COALESCE(quantity, 0)                                               AS quantity,
        COALESCE(unit_price, 0.0)                                           AS unit_price,
        COALESCE(discount, 0.0)                                             AS discount,

        -- Derived Financial Metrics
        (COALESCE(quantity, 0) * COALESCE(unit_price, 0.0))                 AS gross_amount,
        (COALESCE(quantity, 0) * COALESCE(unit_price, 0.0)
         - COALESCE(discount, 0.0))                                          AS total_amount,
        (COALESCE(quantity, 0) * COALESCE(unit_price, 0.0)
         * (1 - COALESCE(discount, 0.0)
            / NULLIF(COALESCE(unit_price, 0.0), 0)))                        AS net_amount,

        -- Status
        COALESCE(NULLIF(TRIM(UPPER(status)), ''), 'UNKNOWN')                AS order_status,

        -- Shipping
        TRIM(shipping_address)                                              AS shipping_address,

        -- Fulfillment Metrics
        CASE
            WHEN ship_date IS NOT NULL
                THEN DATEDIFF('day', order_date, ship_date)
            ELSE NULL
        END                                                                 AS fulfillment_days,

        CASE
            WHEN ship_date IS NULL THEN 'pending'
            WHEN DATEDIFF('day', order_date, ship_date) <= 2 THEN 'fast'
            WHEN DATEDIFF('day', order_date, ship_date) <= 5 THEN 'standard'
            WHEN DATEDIFF('day', order_date, ship_date) <= 10 THEN 'normal'
            ELSE 'slow'
        END                                                                 AS fulfillment_tier,

        -- Revenue categorization
        CASE
            WHEN (COALESCE(quantity, 0) * COALESCE(unit_price, 0.0)) >= 1000 THEN 'high_value'
            WHEN (COALESCE(quantity, 0) * COALESCE(unit_price, 0.0)) >= 200 THEN 'medium_value'
            WHEN (COALESCE(quantity, 0) * COALESCE(unit_price, 0.0)) >= 50 THEN 'low_value'
            ELSE 'micro_value'
        END                                                                 AS revenue_tier,

        -- Lineage
        TRIM(source_system)                                                 AS source_system,
        ingestion_timestamp,
        environment
    FROM filtered
),

-- ===========================================================================
-- Status Standardization
-- ===========================================================================
with_normalized_status AS (
    SELECT
        *,
        CASE
            WHEN order_status IN ('COMPLETED', 'DELIVERED', 'SHIPPED') THEN 'completed'
            WHEN order_status IN ('PROCESSING', 'IN_PROGRESS', 'PENDING') THEN 'in_progress'
            WHEN order_status IN ('CANCELLED', 'VOID') THEN 'cancelled'
            WHEN order_status IN ('RETURNED', 'REFUNDED') THEN 'returned'
            ELSE order_status
        END                                                                 AS status_category
    FROM cleansed
)

SELECT * FROM with_normalized_status
