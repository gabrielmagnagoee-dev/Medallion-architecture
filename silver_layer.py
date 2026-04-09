# =============================================================================
# MEDALLION ARCHITECTURE — SILVER LAYER
# Cleanse, validate, deduplicate and conform Bronze data into Silver
# =============================================================================

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, trim, upper, to_timestamp, when, regexp_replace,
    current_timestamp, lit, row_number, coalesce
)
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType, IntegerType
from delta.tables import DeltaTable
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SilverLayer")

spark = SparkSession.builder \
    .appName("Medallion_Silver") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BRONZE_PATH      = "abfss://bronze@<storage_account>.dfs.core.windows.net/sales/orders/"
SILVER_PATH      = "abfss://silver@<storage_account>.dfs.core.windows.net/sales/orders/"
CHECKPOINT_PATH  = "abfss://silver@<storage_account>.dfs.core.windows.net/_checkpoints/sales_orders/"
SILVER_TABLE     = "silver.sales_orders"
QUARANTINE_PATH  = "abfss://silver@<storage_account>.dfs.core.windows.net/_quarantine/sales_orders/"
MERGE_KEY        = "order_id"      # business key for upsert

# ---------------------------------------------------------------------------
# Step 1 — Read from Bronze (stream or batch)
# ---------------------------------------------------------------------------
def read_bronze() -> DataFrame:
    return (
        spark.readStream
            .format("delta")
            .load(BRONZE_PATH)
            # Only process rows not yet seen by Silver
            .filter(col("_layer") == lit("bronze"))
    )

# ---------------------------------------------------------------------------
# Step 2 — Cleanse & cast
# ---------------------------------------------------------------------------
def cleanse(df: DataFrame) -> DataFrame:
    return (
        df
        # Trim string columns
        .withColumn("customer_name",   trim(col("customer_name")))
        .withColumn("country_code",    upper(trim(col("country_code"))))
        .withColumn("order_status",    upper(trim(col("order_status"))))
        # Strip non-numeric characters from phone numbers
        .withColumn("phone",           regexp_replace(col("phone"), r"[^\d+]", ""))
        # Cast types
        .withColumn("order_date",      to_timestamp(col("order_date"), "yyyy-MM-dd'T'HH:mm:ss"))
        .withColumn("amount",          col("amount").cast(DecimalType(18, 2)))
        .withColumn("quantity",        col("quantity").cast(IntegerType()))
        # Nullify empty strings
        .withColumn("email",           when(trim(col("email")) == "", None).otherwise(col("email")))
        # Coalesce nullable business key with a sentinel
        .withColumn("order_id",        coalesce(col("order_id"), lit("UNKNOWN")))
        # Silver audit columns
        .withColumn("_silver_timestamp", current_timestamp())
        .withColumn("_layer",            lit("silver"))
        # Drop raw metadata not needed downstream
        .drop("_source_file")
    )

# ---------------------------------------------------------------------------
# Step 3 — Validate: split good rows from quarantine
# ---------------------------------------------------------------------------
def validate(df: DataFrame):
    is_valid = (
        col("order_id").isNotNull() &
        (col("order_id") != lit("UNKNOWN")) &
        col("order_date").isNotNull() &
        col("amount").isNotNull() &
        (col("amount") > 0) &
        col("customer_name").isNotNull()
    )
    valid_df      = df.filter(is_valid)
    quarantine_df = df.filter(~is_valid).withColumn("_quarantine_reason", lit("failed_null_or_range_check"))
    return valid_df, quarantine_df

# ---------------------------------------------------------------------------
# Step 4 — Deduplicate (keep latest record per business key per micro-batch)
# ---------------------------------------------------------------------------
def deduplicate(df: DataFrame) -> DataFrame:
    window = Window.partitionBy(MERGE_KEY).orderBy(col("_ingestion_timestamp").desc())
    return (
        df.withColumn("_rn", row_number().over(window))
          .filter(col("_rn") == 1)
          .drop("_rn")
    )

# ---------------------------------------------------------------------------
# Step 5 — Upsert into Silver Delta table (SCD Type 1)
# ---------------------------------------------------------------------------
def upsert_to_silver(micro_batch_df: DataFrame, batch_id: int) -> None:
    logger.info(f"Processing batch {batch_id} — rows: {micro_batch_df.count()}")

    clean_df = cleanse(micro_batch_df)
    valid_df, quarantine_df = validate(clean_df)
    deduped_df = deduplicate(valid_df)

    # Write quarantined rows for review
    if quarantine_df.count() > 0:
        (quarantine_df.write
            .format("delta")
            .mode("append")
            .save(QUARANTINE_PATH))
        logger.warning(f"Batch {batch_id}: {quarantine_df.count()} rows sent to quarantine")

    # Upsert (MERGE) into Silver
    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        silver_table = DeltaTable.forPath(spark, SILVER_PATH)
        (silver_table.alias("target")
            .merge(
                deduped_df.alias("source"),
                f"target.{MERGE_KEY} = source.{MERGE_KEY}"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        # First run — create the table
        (deduped_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("order_date")     # partition by date for query pruning
            .save(SILVER_PATH))
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
            USING DELTA LOCATION '{SILVER_PATH}'
        """)

    logger.info(f"Batch {batch_id} upserted successfully")

# ---------------------------------------------------------------------------
# Entry point — structured streaming with foreachBatch
# ---------------------------------------------------------------------------
def run():
    logger.info("=== SILVER LAYER — Starting ===")

    bronze_stream = read_bronze()

    query = (
        bronze_stream.writeStream
            .format("delta")
            .foreachBatch(upsert_to_silver)
            .option("checkpointLocation", CHECKPOINT_PATH)
            .queryName("silver_sales_orders_upsert")
            .trigger(availableNow=True)
            .start()
    )

    query.awaitTermination()

    # Data quality summary
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    logger.info(f"Silver table row count : {silver_df.count():,}")
    logger.info(f"Distinct orders        : {silver_df.select(MERGE_KEY).distinct().count():,}")
    logger.info("=== SILVER LAYER — Complete ===")

if __name__ == "__main__":
    run()
