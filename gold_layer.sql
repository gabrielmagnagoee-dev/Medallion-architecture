-- =============================================================================
-- MEDALLION ARCHITECTURE — GOLD LAYER
-- Business-level aggregations and dimensional models ready for BI / ML
-- Compatible with Azure Databricks SQL / Unity Catalog
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 0. Schema setup
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Business-ready aggregations — overwrite-idempotent, BI/ML ready';


-- =============================================================================
-- MODEL 1 — Daily sales summary (fact table)
-- Grain: one row per (date × country × product_category)
-- =============================================================================
CREATE OR REPLACE TABLE gold.daily_sales_summary
USING DELTA
COMMENT 'Daily revenue and order metrics — refreshed full overwrite'
LOCATION 'abfss://gold@<storage_account>.dfs.core.windows.net/facts/daily_sales_summary/'
PARTITIONED BY (sale_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
AS
SELECT
    DATE_TRUNC('day',  order_date)       AS sale_date,
    YEAR(order_date)                     AS sale_year,
    MONTH(order_date)                    AS sale_month,
    QUARTER(order_date)                  AS sale_quarter,
    DAYOFWEEK(order_date)                AS day_of_week,
    country_code,
    product_category,

    -- Volume
    COUNT(order_id)                      AS total_orders,
    COUNT(DISTINCT customer_id)          AS unique_customers,
    SUM(quantity)                        AS total_units_sold,

    -- Revenue
    ROUND(SUM(amount), 2)                AS gross_revenue,
    ROUND(SUM(CASE WHEN is_return = TRUE THEN amount ELSE 0 END), 2)
                                         AS total_returns,
    ROUND(
        SUM(amount) - SUM(CASE WHEN is_return = TRUE THEN amount ELSE 0 END),
        2
    )                                    AS net_revenue,

    -- Averages
    ROUND(AVG(amount),  2)               AS avg_order_value,
    ROUND(MAX(amount),  2)               AS max_order_value,
    ROUND(MIN(amount),  2)               AS min_order_value,

    CURRENT_TIMESTAMP()                  AS _gold_timestamp

FROM silver.sales_orders
WHERE order_status = 'COMPLETED'
GROUP BY
    DATE_TRUNC('day', order_date),
    YEAR(order_date), MONTH(order_date), QUARTER(order_date), DAYOFWEEK(order_date),
    country_code, product_category;


-- =============================================================================
-- MODEL 2 — Customer 360 dimension (RFM + segment)
-- Grain: one row per customer_id
-- =============================================================================
CREATE OR REPLACE TABLE gold.customer_360
USING DELTA
COMMENT 'Customer 360: RFM metrics and behavioural segments'
LOCATION 'abfss://gold@<storage_account>.dfs.core.windows.net/dimensions/customer_360/'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
AS
WITH

-- Base order metrics per customer
order_metrics AS (
    SELECT
        customer_id,
        MIN(order_date)                                 AS first_order_date,
        MAX(order_date)                                 AS last_order_date,
        COUNT(order_id)                                 AS frequency,
        ROUND(SUM(amount),  2)                          AS lifetime_value,
        ROUND(AVG(amount),  2)                          AS avg_order_value
    FROM silver.sales_orders
    WHERE order_status = 'COMPLETED'
    GROUP BY customer_id
),

-- Average days between consecutive orders per customer
inter_order_days AS (
    SELECT
        customer_id,
        ROUND(AVG(days_between), 1) AS avg_days_between_orders
    FROM (
        SELECT
            customer_id,
            order_date,
            DATEDIFF(
                order_date,
                LAG(order_date) OVER (PARTITION BY customer_id ORDER BY order_date)
            ) AS days_between
        FROM silver.sales_orders
        WHERE order_status = 'COMPLETED'
    )
    WHERE days_between IS NOT NULL
    GROUP BY customer_id
),

-- Join customers dimension with metrics
customer_rfm AS (
    SELECT
        c.customer_id,
        c.customer_name,
        c.email,
        c.country_code,
        c.signup_date,
        m.first_order_date,
        m.last_order_date,
        m.frequency,
        m.lifetime_value,
        m.avg_order_value,
        COALESCE(i.avg_days_between_orders, 0) AS avg_days_between_orders,
        -- Recency in days
        DATEDIFF(CURRENT_DATE(), CAST(m.last_order_date AS DATE)) AS recency_days
    FROM silver.customers            c
    LEFT JOIN order_metrics          m ON c.customer_id = m.customer_id
    LEFT JOIN inter_order_days       i ON c.customer_id = i.customer_id
)

SELECT
    *,
    -- LTV-based segment
    CASE
        WHEN lifetime_value >= 10000  THEN 'VIP'
        WHEN lifetime_value >=  2500  THEN 'High Value'
        WHEN lifetime_value >=   500  THEN 'Mid Value'
        ELSE                               'Low Value'
    END AS customer_segment,
    -- Recency label
    CASE
        WHEN recency_days <=  30 THEN 'Active'
        WHEN recency_days <= 180 THEN 'At Risk'
        ELSE                          'Churned'
    END AS recency_label,
    CURRENT_TIMESTAMP() AS _gold_timestamp
FROM customer_rfm;


-- =============================================================================
-- MODEL 3 — Product performance (monthly ranking)
-- Grain: one row per (month × product)
-- =============================================================================
CREATE OR REPLACE TABLE gold.product_performance
USING DELTA
COMMENT 'Monthly product revenue and units — with rank within each month'
LOCATION 'abfss://gold@<storage_account>.dfs.core.windows.net/facts/product_performance/'
PARTITIONED BY (sale_month)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
AS
SELECT
    DATE_TRUNC('month', order_date)          AS sale_month,
    product_id,
    product_name,
    product_category,
    COUNT(order_id)                          AS total_orders,
    SUM(quantity)                            AS units_sold,
    ROUND(SUM(amount),        2)             AS gross_revenue,
    ROUND(AVG(amount),        2)             AS avg_selling_price,

    -- Rank by revenue within each month (1 = top seller)
    DENSE_RANK() OVER (
        PARTITION BY DATE_TRUNC('month', order_date)
        ORDER BY SUM(amount) DESC
    )                                        AS revenue_rank_monthly,

    -- Rank by units within each month
    DENSE_RANK() OVER (
        PARTITION BY DATE_TRUNC('month', order_date)
        ORDER BY SUM(quantity) DESC
    )                                        AS units_rank_monthly,

    CURRENT_TIMESTAMP()                      AS _gold_timestamp

FROM silver.sales_orders
WHERE order_status = 'COMPLETED'
GROUP BY
    DATE_TRUNC('month', order_date),
    product_id, product_name, product_category;


-- =============================================================================
-- MODEL 4 — Cohort retention matrix
-- Grain: one row per (cohort_month × period_number)
-- =============================================================================
CREATE OR REPLACE TABLE gold.cohort_retention
USING DELTA
COMMENT 'Monthly cohort retention — period 0 = acquisition month'
LOCATION 'abfss://gold@<storage_account>.dfs.core.windows.net/analytics/cohort_retention/'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
AS
WITH

-- One row per customer per active month
customer_activity AS (
    SELECT DISTINCT
        customer_id,
        DATE_TRUNC('month', order_date) AS order_month
    FROM silver.sales_orders
    WHERE order_status = 'COMPLETED'
),

-- Tag each customer with their first (cohort) month
customer_cohorts AS (
    SELECT
        customer_id,
        order_month,
        MIN(order_month) OVER (PARTITION BY customer_id) AS cohort_month
    FROM customer_activity
),

-- Calculate period number (months since first purchase)
cohort_periods AS (
    SELECT
        cohort_month,
        customer_id,
        -- Months elapsed between cohort and activity month
        (YEAR(order_month)  - YEAR(cohort_month))  * 12 +
        (MONTH(order_month) - MONTH(cohort_month)) AS period_number
    FROM customer_cohorts
),

-- Size of each cohort (customers acquired in that month)
cohort_sizes AS (
    SELECT
        cohort_month,
        COUNT(DISTINCT customer_id) AS cohort_size
    FROM cohort_periods
    WHERE period_number = 0
    GROUP BY cohort_month
),

-- Active customers per cohort per period
cohort_activity AS (
    SELECT
        cohort_month,
        period_number,
        COUNT(DISTINCT customer_id) AS active_customers
    FROM cohort_periods
    GROUP BY cohort_month, period_number
)

SELECT
    ca.cohort_month,
    ca.period_number,
    ca.active_customers,
    cs.cohort_size,
    ROUND(ca.active_customers / cs.cohort_size * 100, 2) AS retention_rate_pct,
    CURRENT_TIMESTAMP()                                   AS _gold_timestamp
FROM cohort_activity ca
JOIN cohort_sizes    cs ON ca.cohort_month = cs.cohort_month
ORDER BY ca.cohort_month, ca.period_number;


-- =============================================================================
-- Collect statistics on all Gold tables for query optimiser (CBO)
-- =============================================================================
ANALYZE TABLE gold.daily_sales_summary    COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE gold.customer_360           COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE gold.product_performance    COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE gold.cohort_retention       COMPUTE STATISTICS FOR ALL COLUMNS;


-- =============================================================================
-- Final audit — row counts across all Gold models
-- =============================================================================
SELECT 'daily_sales_summary'  AS model, COUNT(*) AS rows FROM gold.daily_sales_summary  UNION ALL
SELECT 'customer_360'         AS model, COUNT(*) AS rows FROM gold.customer_360          UNION ALL
SELECT 'product_performance'  AS model, COUNT(*) AS rows FROM gold.product_performance   UNION ALL
SELECT 'cohort_retention'     AS model, COUNT(*) AS rows FROM gold.cohort_retention
ORDER BY model;
