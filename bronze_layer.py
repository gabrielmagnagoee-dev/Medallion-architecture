# =============================================================================
# MEDALLION ARCHITECTURE — BRONZE LAYER
# Raw ingestion: land data as-is from source systems into Delta Lake
# =============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit
from delta.tables import DeltaTable
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeLayer")

# ---------------------------------------------------------------------------
# Spark session — in Azure Databricks this is already available as `spark`
# ---------------------------------------------------------------------------
spark = SparkSession.builder \
    .appName("Medallion_Bronze") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SOURCE_PATH      = "abfss://raw@<storage_account>.dfs.core.windows.net/sales/orders/"
BRONZE_PATH      = "abfss://bronze@<storage_account>.dfs.core.windows.net/sales/orders/"
CHECKPOINT_PATH  = "abfss://bronze@<storage_account>.dfs.core.windows.net/_checkpoints/sales_orders/"
BRONZE_TABLE     = "bronze.sales_orders"
SOURCE_FORMAT    = "json"          # csv | parquet | json | avro
TRIGGER_ONCE     = True            # set False for continuous streaming

# ---------------------------------------------------------------------------
# Helper: initialise Delta table schema on first run
# ---------------------------------------------------------------------------
def ensure_bronze_table_exists(path: str, table_name: str) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        logger.info(f"Creating Bronze Delta table at {path}")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name}
            USING DELTA
            LOCATION '{path}'
        """)

# ---------------------------------------------------------------------------
# Auto Loader — incrementally ingest new files from ADLS Gen2
# ---------------------------------------------------------------------------
def read_bronze_stream():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", SOURCE_FORMAT)
            .option("cloudFiles.schemaLocation", CHECKPOINT_PATH + "schema/")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(SOURCE_PATH)
            # ----------------------------------------------------------------
            # Metadata columns — critical for lineage and debugging
            # ----------------------------------------------------------------
            .withColumn("_ingestion_timestamp", current_timestamp())
            .withColumn("_source_file",         input_file_name())
            .withColumn("_layer",               lit("bronze"))
    )

# ---------------------------------------------------------------------------
# Write stream → Delta (append-only; Bronze is immutable raw)
# ---------------------------------------------------------------------------
def write_bronze_stream(df):
    writer = (
        df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", CHECKPOINT_PATH)
            .option("mergeSchema", "true")        # handles schema evolution
            .queryName("bronze_sales_orders_ingest")
    )

    if TRIGGER_ONCE:
        return writer.trigger(availableNow=True).start(BRONZE_PATH)
    else:
        return writer.trigger(processingTime="60 seconds").start(BRONZE_PATH)

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def run():
    logger.info("=== BRONZE LAYER — Starting ingestion ===")
    ensure_bronze_table_exists(BRONZE_PATH, BRONZE_TABLE)

    raw_df  = read_bronze_stream()
    query   = write_bronze_stream(raw_df)

    if TRIGGER_ONCE:
        query.awaitTermination()
        logger.info("=== BRONZE LAYER — Batch complete ===")
    else:
        logger.info("=== BRONZE LAYER — Streaming active ===")
        query.awaitTermination()

    # Quick audit
    bronze_count = spark.read.format("delta").load(BRONZE_PATH).count()
    logger.info(f"Bronze table row count: {bronze_count:,}")

if __name__ == "__main__":
    run()
