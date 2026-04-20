-- =============================================================================
-- Data Lake Architecture — Business Analytics Queries
-- Author: Sekouna KABA
-- Description: Production-ready Athena queries for business intelligence
--              reporting, covering revenue, customer analytics, product
--              performance, and operational metrics.
-- =============================================================================

-- *****************************************************************************
-- 1. REVENUE ANALYTICS
-- *****************************************************************************

-- Monthly revenue trend with YoY comparison
SELECT
    order_year,
    order_month,
    SUM(total_amount)                                    AS current_month_revenue,
    SUM(net_amount)                                      AS current_month_net_revenue,
    COUNT(DISTINCT order_id)                             AS total_orders,
    COUNT(DISTINCT customer_id)                          AS unique_customers,
    AVG(total_amount)                                    AS avg_order_value,
    SUM(discount)                                        AS total_discounts,
    SUM(total_amount) - LAG(SUM(total_amount), 12) OVER (
        PARTITION BY product_category
        ORDER BY order_year, order_month
    ) AS yoy_revenue_delta,
    CASE
        WHEN LAG(SUM(total_amount), 12) OVER (
            PARTITION BY product_category
            ORDER BY order_year, order_month
        ) > 0
        THEN (SUM(total_amount) - LAG(SUM(total_amount), 12) OVER (
            PARTITION BY product_category
            ORDER BY order_year, order_month
        )) * 100.0 / LAG(SUM(total_amount), 12) OVER (
            PARTITION BY product_category
            ORDER BY order_year, order_month
        )
        ELSE NULL
    END AS yoy_growth_pct
FROM datalake_analytics_dev.fct_orders_enriched
WHERE order_status != 'cancelled'
GROUP BY order_year, order_month
ORDER BY order_year DESC, order_month DESC;

-- Revenue breakdown by product category and sub-category
SELECT
    product_category,
    product_sub_category,
    COUNT(DISTINCT order_id)              AS order_count,
    SUM(total_amount)                     AS total_revenue,
    SUM(net_amount)                       AS net_revenue,
    AVG(total_amount)                     AS avg_order_value,
    SUM(quantity)                         AS units_sold,
    SUM(discount)                         AS total_discount,
    SUM(discount) / SUM(total_amount) * 100.0 AS discount_rate_pct,
    COUNT(DISTINCT customer_id)           AS customer_count
FROM datalake_analytics_dev.fct_orders_enriched
WHERE order_status != 'cancelled'
GROUP BY product_category, product_sub_category
ORDER BY total_revenue DESC;

-- Revenue by geography
SELECT
    customer_country,
    customer_city,
    COUNT(DISTINCT order_id)              AS order_count,
    SUM(total_amount)                     AS total_revenue,
    AVG(total_amount)                     AS avg_order_value,
    COUNT(DISTINCT customer_id)           AS customer_count,
    SUM(quantity)                         AS units_sold
FROM datalake_analytics_dev.fct_orders_enriched
WHERE order_status != 'cancelled'
GROUP BY customer_country, customer_city
HAVING SUM(total_amount) > 1000
ORDER BY total_revenue DESC
LIMIT 100;

-- *****************************************************************************
-- 2. CUSTOMER ANALYTICS
-- *****************************************************************************

-- Customer cohort analysis (monthly)
WITH first_orders AS (
    SELECT
        customer_id,
        DATE_TRUNC('month', MIN(order_date)) AS cohort_month
    FROM datalake_analytics_dev.fct_orders_enriched
    WHERE order_status != 'cancelled'
    GROUP BY customer_id
),
cohort_data AS (
    SELECT
        fo.cohort_month,
        DATE_TRUNC('month', o.order_date) AS activity_month,
        DATEDIFF('month', fo.cohort_month, DATE_TRUNC('month', o.order_date)) AS months_since_first,
        COUNT(DISTINCT o.order_id) AS orders,
        SUM(o.net_amount) AS revenue,
        COUNT(DISTINCT o.customer_id) AS customers
    FROM datalake_analytics_dev.fct_orders_enriched o
    JOIN first_orders fo ON o.customer_id = fo.customer_id
    WHERE o.order_status != 'cancelled'
    GROUP BY fo.cohort_month, DATE_TRUNC('month', o.order_date)
)
SELECT
    cohort_month,
    months_since_first,
    customers,
    orders,
    revenue,
    customers * 100.0 / FIRST_VALUE(customers) OVER (
        PARTITION BY cohort_month ORDER BY months_since_first
    ) AS retention_pct
FROM cohort_data
WHERE months_since_first <= 12
ORDER BY cohort_month DESC, months_since_first;

-- Customer lifetime value distribution
SELECT
    ltv_segment,
    churn_risk,
    COUNT(*)                                          AS customer_count,
    AVG(total_revenue)                                AS avg_revenue,
    AVG(total_orders)                                 AS avg_orders,
    AVG(customer_tenure_days)                         AS avg_tenure_days,
    AVG(return_rate_pct)                              AS avg_return_rate,
    MIN(total_revenue)                                AS min_revenue,
    MAX(total_revenue)                                AS max_revenue,
    PERCENTILE_CONT(0.5) WITHIN GROUP (
        ORDER BY total_revenue
    ) AS median_revenue
FROM datalake_analytics_dev.dim_customers
GROUP BY ltv_segment, churn_risk
ORDER BY avg_revenue DESC;

-- RFM segmentation analysis
SELECT
    rfm_segment,
    COUNT(*)                                          AS customer_count,
    AVG(total_revenue)                                AS avg_revenue,
    AVG(days_since_last_order)                        AS avg_recency,
    AVG(total_orders)                                 AS avg_frequency,
    AVG(churn_risk)                                   AS churn_risk_avg
FROM datalake_analytics_dev.dim_customers
GROUP BY rfm_segment
ORDER BY avg_revenue DESC;

-- Churn risk analysis by segment
SELECT
    churn_risk,
    original_segment,
    COUNT(*)                                          AS customer_count,
    AVG(total_revenue)                                AS avg_revenue,
    AVG(days_since_last_order)                        AS avg_days_since_last_order,
    AVG(total_orders)                                 AS avg_total_orders,
    SUM(total_returns)                                AS total_returns
FROM datalake_analytics_dev.dim_customers
GROUP BY churn_risk, original_segment
ORDER BY churn_risk DESC, avg_revenue DESC;

-- *****************************************************************************
-- 3. PRODUCT PERFORMANCE
-- *****************************************************************************

-- Top products by revenue
SELECT
    product_id,
    product_name,
    product_category,
    product_sub_category,
    COUNT(DISTINCT order_id)              AS times_ordered,
    SUM(quantity)                         AS total_units,
    SUM(total_amount)                     AS total_revenue,
    SUM(net_amount)                       AS net_revenue,
    AVG(total_amount)                     AS avg_order_value,
    COUNT(DISTINCT customer_id)           AS unique_buyers,
    COUNT(DISTINCT customer_id) * 100.0 /
        (SELECT COUNT(DISTINCT customer_id)
         FROM datalake_analytics_dev.dim_customers)
                                        AS market_penetration_pct
FROM datalake_analytics_dev.fct_orders_enriched
WHERE order_status != 'cancelled'
GROUP BY product_id, product_name, product_category, product_sub_category
ORDER BY total_revenue DESC
LIMIT 50;

-- Product return rate analysis
SELECT
    product_category,
    product_sub_category,
    COUNT(DISTINCT CASE WHEN order_status = 'returned' THEN order_id END)
                                        AS returned_orders,
    COUNT(DISTINCT order_id)             AS total_orders,
    COUNT(DISTINCT CASE WHEN order_status = 'returned' THEN order_id END)
        * 100.0 / COUNT(DISTINCT order_id)
                                        AS return_rate_pct,
    SUM(CASE WHEN order_status = 'returned' THEN total_amount ELSE 0 END)
                                        AS returned_revenue
FROM datalake_analytics_dev.fct_orders_enriched
GROUP BY product_category, product_sub_category
HAVING COUNT(DISTINCT order_id) > 10
ORDER BY return_rate_pct DESC;

-- *****************************************************************************
-- 4. OPERATIONAL METRICS
-- *****************************************************************************

-- Order fulfillment performance
SELECT
    order_year,
    order_month,
    COUNT(*)                                        AS total_orders,
    COUNT(*) FILTER (WHERE fulfillment_category = 'fast')
                                                    AS fast_fulfillments,
    COUNT(*) FILTER (WHERE fulfillment_category = 'normal')
                                                    AS normal_fulfillments,
    COUNT(*) FILTER (WHERE fulfillment_category = 'slow')
                                                    AS slow_fulfillments,
    COUNT(*) FILTER (WHERE fulfillment_category = 'pending')
                                                    AS pending_fulfillments,
    AVG(fulfillment_days)                           AS avg_fulfillment_days,
    PERCENTILE_CONT(0.95) WITHIN GROUP (
        ORDER BY fulfillment_days
    ) AS p95_fulfillment_days,
    COUNT(*) FILTER (WHERE is_priority_order)
                                                    AS priority_orders,
    COUNT(*) FILTER (WHERE is_priority_order AND fulfillment_category = 'slow')
                                                    AS priority_late_orders
FROM datalake_analytics_dev.fct_orders_enriched
WHERE fulfillment_days IS NOT NULL
GROUP BY order_year, order_month
ORDER BY order_year DESC, order_month DESC;

-- Priority order SLA tracking
SELECT
    DATE_TRUNC('month', order_date) AS month,
    COUNT(*) FILTER (WHERE is_priority_order)                    AS priority_orders,
    COUNT(*) FILTER (WHERE is_priority_order
                     AND fulfillment_category = 'fast')           AS priority_fast,
    COUNT(*) FILTER (WHERE is_priority_order
                     AND fulfillment_category = 'normal')         AS priority_normal,
    COUNT(*) FILTER (WHERE is_priority_order
                     AND fulfillment_category = 'slow')           AS priority_slow,
    COUNT(*) FILTER (WHERE is_priority_order AND fulfillment_category IN ('fast', 'normal'))
        * 100.0 / NULLIF(COUNT(*) FILTER (WHERE is_priority_order), 0)
                                                                  AS priority_sla_pct
FROM datalake_analytics_dev.fct_orders_enriched
WHERE is_priority_order
GROUP BY DATE_TRUNC('month', order_date)
ORDER BY month DESC;

-- *****************************************************************************
-- 5. DATA QUALITY & GOVERNANCE
-- *****************************************************************************

-- Row counts per table (data freshness check)
SELECT 'fct_orders_enriched' AS table_name, COUNT(*) AS row_count
FROM datalake_analytics_dev.fct_orders_enriched
UNION ALL
SELECT 'dim_customers', COUNT(*)
FROM datalake_analytics_dev.dim_customers
UNION ALL
SELECT 'daily_revenue_summary', COUNT(*)
FROM datalake_analytics_dev.daily_revenue_summary;

-- Partition coverage analysis
SELECT
    'fct_orders_enriched' AS table_name,
    order_year,
    order_month,
    COUNT(*) AS records,
    MIN(ingestion_timestamp) AS earliest_ingestion,
    MAX(ingestion_timestamp) AS latest_ingestion
FROM datalake_analytics_dev.fct_orders_enriched
GROUP BY order_year, order_month
ORDER BY order_year DESC, order_month DESC;

-- Null rate analysis for key columns
SELECT
    COUNT(*) AS total_records,
    COUNT(*) FILTER (WHERE customer_id IS NULL) AS null_customer_id,
    COUNT(*) FILTER (WHERE order_id IS NULL) AS null_order_id,
    COUNT(*) FILTER (WHERE product_id IS NULL) AS null_product_id,
    COUNT(*) FILTER (WHERE order_date IS NULL) AS null_order_date,
    COUNT(*) FILTER (WHERE total_amount IS NULL OR total_amount = 0) AS zero_or_null_amount
FROM datalike_analytics_dev.fct_orders_enriched;
