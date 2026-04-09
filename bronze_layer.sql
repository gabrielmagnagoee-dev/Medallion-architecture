-- =============================================================================
-- MEDALLION ARCHITECTURE — BRONZE LAYER
-- Raw ingestion: land data as-is from source systems into Delta Lake
-- Compatible with Azure Databricks SQL / Unity Catalog
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 0. Database / Schema setup
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Raw ingestion layer — append-only, no transformations';


-- -----------------------------------------------------------------------------
-- 1. Target table — append-only, schema-on-read, full source fidelity
--    All business columns are STRING to preserve exactly what arrived.
--    Metadata columns track lineage.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.sales_orders (

    -- ── Raw business columns (kept as STRING — no casting here) ──────────────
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

    -- ── Lineage / audit columns ───────────────────────────────────────────────
    _ingestion_timestamp TIMESTAMP   NOT NULL,
    _source_file         STRING,
    _layer               STRING      NOT NULL DEFAULT 'bronze'
)
USING DELTA
COMMENT 'Bronze: raw sales orders — append-only, never update or delete'
LOCATION 'abfss://bronze@<storage_account>.dfs.core.windows.net/sales/orders/'
TBLPROPERTIES (
    'delta.appendOnly'                     = 'true',   -- prevents accidental UPDATE/DELETE
    'delta.autoOptimize.optimizeWrite'     = 'true',
    'delta.autoOptimize.autoCompact'       = 'true'
);


-- -----------------------------------------------------------------------------
-- 2. Auto Loader ingestion — reads new files incrementally from ADLS Gen2
--    Run this as a Databricks SQL streaming job or scheduled notebook.
--    COPY INTO is the SQL-native equivalent of Auto Loader for batch triggers.
-- -----------------------------------------------------------------------------
COPY INTO bronze.sales_orders
FROM (
    SELECT
        order_id,
        customer_id,
        customer_name,
        email,
        phone,
        country_code,
        product_id,
        product_name,
        product_category,
        quantity,
        amount,
        order_status,
        order_date,
        is_return,
        -- Metadata injected at ingest time
        CURRENT_TIMESTAMP()         AS _ingestion_timestamp,
        _metadata.file_path         AS _source_file,
        'bronze'                    AS _layer
    FROM 'abfss://raw@<storage_account>.dfs.core.windows.net/sales/orders/'
)
FILEFORMAT = JSON
PATTERN    = '*.json'
FORMAT_OPTIONS (
    'inferSchema'         = 'true',
    'multiLine'           = 'false',
    'ignoreCorruptFiles'  = 'true'   -- bad files are logged, not fatal
)
COPY_OPTIONS (
    'mergeSchema' = 'true',          -- handles upstream column additions
    'force'       = 'false'          -- only load files not yet seen (idempotent)
);


-- -----------------------------------------------------------------------------
-- 3. Post-load audit
-- -----------------------------------------------------------------------------
SELECT
    DATE_TRUNC('hour', _ingestion_timestamp)  AS ingest_hour,
    COUNT(*)                                   AS rows_loaded,
    COUNT(DISTINCT _source_file)               AS files_processed
FROM bronze.sales_orders
GROUP BY 1
ORDER BY 1 DESC
LIMIT 24;
