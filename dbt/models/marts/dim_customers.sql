-- =============================================================================
-- Mart Model: dim_customers
-- Author: Sekouna KABA
-- Description: Enriched customer dimension with order aggregates, RFM scores,
--              lifetime value segmentation, and churn risk indicators.
--              This table drives customer analytics and segmentation.
-- =============================================================================

{{ config(
    materialized = 'table',
    tags = ['marts', 'dimension', 'customers', 'daily']
) }}

WITH customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

-- ===========================================================================
-- Order Aggregates per Customer
-- ===========================================================================
customer_order_metrics AS (
    SELECT
        customer_id,
        COUNT(DISTINCT order_id)                                             AS total_orders,
        COUNT(DISTINCT order_id)                                             AS order_frequency,
        SUM(gross_amount)                                                    AS total_gross_revenue,
        SUM(total_amount)                                                    AS total_revenue,
        SUM(net_amount)                                                      AS total_net_revenue,
        AVG(total_amount)                                                    AS avg_order_value,
        SUM(quantity)                                                        AS total_items_ordered,
        COUNT(DISTINCT product_id)                                           AS unique_products_purchased,
        MIN(order_date)                                                      AS first_order_date,
        MAX(order_date)                                                      AS last_order_date,
        SUM(CASE WHEN status_category = 'returned' THEN 1 ELSE 0 END)       AS total_returns,
        SUM(CASE WHEN status_category = 'cancelled' THEN 1 ELSE 0 END)      AS total_cancellations,
        SUM(CASE WHEN fulfillment_tier = 'slow' THEN 1 ELSE 0 END)          AS slow_fulfillments,
        COUNT(DISTINCT DATE_TRUNC('month', order_date))                      AS active_months,
        -- Monetary tier
        NTILE(5) OVER (ORDER BY SUM(total_amount) DESC)                     AS monetary_quintile,
        -- Frequency tier
        NTILE(5) OVER (ORDER BY COUNT(DISTINCT order_id) DESC)               AS frequency_quintile
    FROM orders
    WHERE status_category != 'cancelled'
    GROUP BY customer_id
),

-- ===========================================================================
-- Recency Score
-- ===========================================================================
customer_recency AS (
    SELECT
        customer_id,
        DATEDIFF('day', MAX(order_date), CURRENT_TIMESTAMP)                 AS days_since_last_order,
        NTILE(5) OVER (ORDER BY DATEDIFF('day', MAX(order_date), CURRENT_TIMESTAMP) DESC)
                                                                                AS recency_quintile
    FROM orders
    WHERE status_category != 'cancelled'
    GROUP BY customer_id
),

-- ===========================================================================
-- Build Final Dimension
-- ===========================================================================
dim_customers AS (
    SELECT
        -- Customer identifiers
        c.customer_id,
        c.first_name,
        c.last_name,
        c.email,
        c.email_domain,
        c.phone_normalized,
        c.phone_raw,
        c.address,
        c.city,
        c.country_iso,
        c.postal_code,
        c.registration_date,
        c.segment AS original_segment,
        c.source_system,

        -- Order metrics
        COALESCE(m.total_orders, 0)                                          AS total_orders,
        COALESCE(m.total_revenue, 0.0)                                      AS total_revenue,
        COALESCE(m.total_net_revenue, 0.0)                                  AS total_net_revenue,
        COALESCE(m.avg_order_value, 0.0)                                    AS avg_order_value,
        COALESCE(m.total_items_ordered, 0)                                  AS total_items_ordered,
        COALESCE(m.unique_products_purchased, 0)                            AS unique_products,
        COALESCE(m.total_returns, 0)                                        AS total_returns,
        COALESCE(m.total_cancellations, 0)                                  AS total_cancellations,
        COALESCE(m.slow_fulfillments, 0)                                    AS slow_fulfillments,
        COALESCE(m.active_months, 0)                                        AS active_months,

        -- Date metrics
        m.first_order_date,
        m.last_order_date,

        -- Tenure
        CASE
            WHEN m.first_order_date IS NOT NULL
                THEN DATEDIFF('day', DATE(m.first_order_date), CURRENT_DATE)
            WHEN c.registration_date IS NOT NULL
                THEN DATEDIFF('day', c.registration_date, CURRENT_DATE)
            ELSE NULL
        END                                                                 AS customer_tenure_days,

        -- RFM Scores (1-5, 5 is best)
        COALESCE(r.recency_quintile, 0)                                     AS recency_score,
        COALESCE(m.frequency_quintile, 0)                                   AS frequency_score,
        COALESCE(m.monetary_quintile, 0)                                    AS monetary_score,

        -- RFM composite segment
        COALESCE(
            CAST(r.recency_quintile AS VARCHAR) || '-' ||
            CAST(m.frequency_quintile AS VARCHAR) || '-' ||
            CAST(m.monetary_quintile AS VARCHAR),
            '0-0-0'
        )                                                                   AS rfm_segment,

        -- Recency
        COALESCE(r.days_since_last_order, 9999)                             AS days_since_last_order,

        -- Lifetime value segment
        CASE
            WHEN COALESCE(m.total_revenue, 0) >= 10000 THEN 'vip'
            WHEN COALESCE(m.total_revenue, 0) >= 5000 THEN 'high'
            WHEN COALESCE(m.total_revenue, 0) >= 1000 THEN 'medium'
            WHEN COALESCE(m.total_revenue, 0) >= 100 THEN 'low'
            WHEN COALESCE(m.total_revenue, 0) > 0 THEN 'prospect'
            ELSE 'inactive'
        END                                                                 AS ltv_segment,

        -- Churn risk
        CASE
            WHEN r.days_since_last_order > 180 THEN 'high'
            WHEN r.days_since_last_order > 90 THEN 'medium'
            WHEN r.days_since_last_order IS NULL THEN 'new'
            ELSE 'low'
        END                                                                 AS churn_risk,

        -- Return rate
        CASE
            WHEN COALESCE(m.total_orders, 0) > 0
                THEN ROUND(CAST(m.total_returns AS DOUBLE) / m.total_orders * 100, 2)
            ELSE 0.0
        END                                                                 AS return_rate_pct,

        -- Active customer flag
        CASE
            WHEN r.days_since_last_order <= 90 THEN TRUE
            ELSE FALSE
        END                                                                 AS is_active_customer,

        -- Order recency label
        CASE
            WHEN r.days_since_last_order <= 7 THEN 'this_week'
            WHEN r.days_since_last_order <= 30 THEN 'this_month'
            WHEN r.days_since_last_order <= 90 THEN 'this_quarter'
            WHEN r.days_since_last_order <= 180 THEN 'this_half_year'
            WHEN r.days_since_last_order <= 365 THEN 'this_year'
            ELSE 'over_a_year'
        END                                                                 AS last_order_recency,

        -- Lineage
        c.ingestion_timestamp,
        c.environment

    FROM customers c
    LEFT JOIN customer_order_metrics m ON c.customer_id = m.customer_id
    LEFT JOIN customer_recency r ON c.customer_id = r.customer_id
)

SELECT * FROM dim_customers
