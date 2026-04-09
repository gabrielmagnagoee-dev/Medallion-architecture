-- =============================================================================
-- MEDALLION ARCHITECTURE — SILVER LAYER
-- Cleanse, validate, deduplicate and conform Bronze → Silver
-- Compatible with Azure Databricks SQL / Unity Catalog
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 0. Schema setup
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Cleansed and conformed layer — SCD Type 1 upserts via MERGE';


-- -----------------------------------------------------------------------------
-- 1. Quarantine table — receives rows that fail validation
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver._quarantine_sales_orders (
    -- Mirrors all Bronze columns
    order_id            STRING,
    customer_id         STRING,
    customer_name       STRING,
    email               STRING,
    phone               STRING,
    country_code        STRING,
    product_id          STRING,
    product_name        STRING,
    product_category    STRING,
    quantity            STRING,
    amount              STRING,
    order_status        STRING,
    order_date          STRING,
    is_return           STRING,
    _ingestion_timestamp TIMESTAMP,
    _source_file         STRING,
    -- Quarantine metadata
    _quarantine_reason  STRING      NOT NULL,
    _quarantine_ts      TIMESTAMP   NOT NULL
)
USING DELTA
COMMENT 'Rows that failed Silver validation — review and remediate'
LOCATION 'abfss://silver@<storage_account>.dfs.core.windows.net/_quarantine/sales_orders/'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);


-- -----------------------------------------------------------------------------
-- 2. Silver target table — typed, clean, deduplicated
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.sales_orders (
    order_id             STRING        NOT NULL,
    customer_id          STRING,
    customer_name        STRING,
    email                STRING,
    phone                STRING,
    country_code         STRING,
    product_id           STRING,
    product_name         STRING,
    product_category     STRING,
    quantity             INT,
    amount               DECIMAL(18,2),
    order_status         STRING,
    order_date           TIMESTAMP,
    is_return            BOOLEAN,
    _ingestion_timestamp TIMESTAMP,
    _silver_timestamp    TIMESTAMP     NOT NULL,
    _layer               STRING        NOT NULL  DEFAULT 'silver'
)
USING DELTA
COMMENT 'Silver: cleansed and conformed sales orders — SCD Type 1'
LOCATION 'abfss://silver@<storage_account>.dfs.core.windows.net/sales/orders/'
PARTITIONED BY (order_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true',
    'delta.enableChangeDataFeed'       = 'true'  -- enables downstream CDC reads
);


-- -----------------------------------------------------------------------------
-- 3. Stage view — applies all cleansing and dedup logic on top of Bronze
--    Used by both the MERGE and the quarantine INSERT below.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TEMPORARY VIEW vw_bronze_staged AS
WITH

-- 3a. Cast & cleanse every column
cleansed AS (
    SELECT
        NULLIF(TRIM(order_id),        '')                              AS order_id,
        NULLIF(TRIM(customer_id),     '')                              AS customer_id,
        TRIM(customer_name)                                            AS customer_name,
        NULLIF(LOWER(TRIM(email)),    '')                              AS email,
        REGEXP_REPLACE(phone, r'[^\d+]', '')                          AS phone,
        UPPER(TRIM(country_code))                                      AS country_code,
        NULLIF(TRIM(product_id),      '')                              AS product_id,
        TRIM(product_name)                                             AS product_name,
        TRIM(product_category)                                         AS product_category,
        TRY_CAST(quantity    AS INT)                                   AS quantity,
        TRY_CAST(amount      AS DECIMAL(18,2))                         AS amount,
        UPPER(TRIM(order_status))                                      AS order_status,
        TRY_TO_TIMESTAMP(order_date, 'yyyy-MM-dd\'T\'HH:mm:ss')       AS order_date,
        CASE UPPER(TRIM(is_return))
            WHEN 'TRUE'  THEN TRUE
            WHEN '1'     THEN TRUE
            ELSE FALSE
        END                                                            AS is_return,
        _ingestion_timestamp,
        _source_file
    FROM bronze.sales_orders
),

-- 3b. Tag rows as valid or invalid
validated AS (
    SELECT
        *,
        CASE
            WHEN order_id     IS NULL           THEN 'null_order_id'
            WHEN order_date   IS NULL           THEN 'null_or_unparseable_order_date'
            WHEN amount       IS NULL           THEN 'null_amount'
            WHEN amount       <= 0              THEN 'amount_not_positive'
            WHEN customer_name IS NULL          THEN 'null_customer_name'
            ELSE NULL
        END AS _validation_error
    FROM cleansed
),

-- 3c. Deduplicate: keep the latest ingested record per order_id
deduped AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY order_id
                ORDER BY _ingestion_timestamp DESC
            ) AS _rn
        FROM validated
        WHERE _validation_error IS NULL   -- only deduplicate valid rows
    )
    WHERE _rn = 1
)

SELECT
    order_id, customer_id, customer_name, email, phone,
    country_code, product_id, product_name, product_category,
    quantity, amount, order_status, order_date, is_return,
    _ingestion_timestamp
FROM deduped;


-- -----------------------------------------------------------------------------
-- 4. Quarantine — insert invalid rows for review
-- -----------------------------------------------------------------------------
INSERT INTO silver._quarantine_sales_orders
SELECT
    order_id, customer_id, customer_name, email, phone,
    country_code, product_id, product_name, product_category,
    quantity, amount, order_status, order_date, is_return,
    _ingestion_timestamp, _source_file,
    _validation_error   AS _quarantine_reason,
    CURRENT_TIMESTAMP() AS _quarantine_ts
FROM (
    SELECT
        *,
        CASE
            WHEN NULLIF(TRIM(order_id),    '') IS NULL THEN 'null_order_id'
            WHEN TRY_TO_TIMESTAMP(order_date, 'yyyy-MM-dd\'T\'HH:mm:ss') IS NULL THEN 'null_or_unparseable_order_date'
            WHEN TRY_CAST(amount AS DECIMAL(18,2)) IS NULL THEN 'null_amount'
            WHEN TRY_CAST(amount AS DECIMAL(18,2)) <= 0    THEN 'amount_not_positive'
            WHEN NULLIF(TRIM(customer_name), '') IS NULL   THEN 'null_customer_name'
            ELSE NULL
        END AS _validation_error
    FROM bronze.sales_orders
)
WHERE _validation_error IS NOT NULL;


-- -----------------------------------------------------------------------------
-- 5. MERGE — upsert valid rows into Silver (SCD Type 1)
-- -----------------------------------------------------------------------------
MERGE INTO silver.sales_orders AS target
USING (
    SELECT
        *,
        CURRENT_TIMESTAMP() AS _silver_timestamp,
        'silver'            AS _layer
    FROM vw_bronze_staged
) AS source
ON target.order_id = source.order_id

-- Update existing records with the latest values
WHEN MATCHED THEN UPDATE SET
    customer_id          = source.customer_id,
    customer_name        = source.customer_name,
    email                = source.email,
    phone                = source.phone,
    country_code         = source.country_code,
    product_id           = source.product_id,
    product_name         = source.product_name,
    product_category     = source.product_category,
    quantity             = source.quantity,
    amount               = source.amount,
    order_status         = source.order_status,
    order_date           = source.order_date,
    is_return            = source.is_return,
    _ingestion_timestamp = source._ingestion_timestamp,
    _silver_timestamp    = source._silver_timestamp,
    _layer               = source._layer

-- Insert brand-new orders
WHEN NOT MATCHED THEN INSERT *;


-- -----------------------------------------------------------------------------
-- 6. Post-merge data quality summary
-- -----------------------------------------------------------------------------
SELECT
    COUNT(*)                                        AS total_silver_rows,
    COUNT(DISTINCT order_id)                        AS distinct_orders,
    COUNT(DISTINCT customer_id)                     AS distinct_customers,
    SUM(CASE WHEN email IS NULL THEN 1 ELSE 0 END)  AS missing_email_count,
    MIN(order_date)                                 AS earliest_order,
    MAX(order_date)                                 AS latest_order
FROM silver.sales_orders;
