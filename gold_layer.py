# =============================================================================
# MEDALLION ARCHITECTURE — GOLD LAYER
# Business-level aggregations and dimensional models ready for consumption
# =============================================================================

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, sum as _sum, count, countDistinct, avg, max as _max, min as _min,
    date_trunc, year, month, quarter, dayofweek,
    when, lit, current_timestamp, round as _round,
    rank, dense_rank, lag, datediff
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("GoldLayer")

spark = SparkSession.builder \
    .appName("Medallion_Gold") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "8")  # tune for cluster size

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SILVER_PATH         = "abfss://silver@<storage_account>.dfs.core.windows.net/sales/orders/"
SILVER_CUSTOMERS    = "abfss://silver@<storage_account>.dfs.core.windows.net/crm/customers/"
GOLD_BASE           = "abfss://gold@<storage_account>.dfs.core.windows.net/"

GOLD_PATHS = {
    "daily_sales":        GOLD_BASE + "facts/daily_sales_summary/",
    "customer_360":       GOLD_BASE + "dimensions/customer_360/",
    "product_performance":GOLD_BASE + "facts/product_performance/",
    "cohort_retention":   GOLD_BASE + "analytics/cohort_retention/",
}

GOLD_TABLES = {
    "daily_sales":        "gold.daily_sales_summary",
    "customer_360":       "gold.customer_360",
    "product_performance":"gold.product_performance",
    "cohort_retention":   "gold.cohort_retention",
}

# ---------------------------------------------------------------------------
# Read Silver sources
# ---------------------------------------------------------------------------
def read_silver_orders() -> DataFrame:
    return spark.read.format("delta").load(SILVER_PATH)                                                                                     

def read_silver_customers() -> DataFrame:
    return spark.read.format("delta").load(SILVER_CUSTOMERS)

# ---------------------------------------------------------------------------
# Gold model 1 — Daily sales summary (fact table)
# ---------------------------------------------------------------------------
def build_daily_sales(orders: DataFrame) -> DataFrame:
    return (
        orders
        .withColumn("sale_date",    date_trunc("day",     col("order_date")))
        .withColumn("sale_year",    year(col("order_date")))
        .withColumn("sale_month",   month(col("order_date")))
        .withColumn("sale_quarter", quarter(col("order_date")))
        .withColumn("day_of_week",  dayofweek(col("order_date")))
        .filter(col("order_status") == "COMPLETED")
        .groupBy("sale_date", "sale_year", "sale_month", "sale_quarter",
                 "day_of_week", "country_code", "product_category")
        .agg(
            count("order_id")                   .alias("total_orders"),
            countDistinct("customer_id")        .alias("unique_customers"),
            _sum("amount")                      .alias("gross_revenue"),
            _sum(when(col("is_return") == True, col("amount")).otherwise(0))
                                                .alias("total_returns"),
            avg("amount")                       .alias("avg_order_value"),
            _max("amount")                      .alias("max_order_value"),
            _sum("quantity")                    .alias("total_units_sold"),
        )
        .withColumn("net_revenue",  _round(col("gross_revenue") - col("total_returns"), 2))
        .withColumn("avg_order_value", _round(col("avg_order_value"), 2))
        .withColumn("_gold_timestamp", current_timestamp())
    )

# ---------------------------------------------------------------------------
# Gold model 2 — Customer 360 dimension
# ---------------------------------------------------------------------------
def build_customer_360(orders: DataFrame, customers: DataFrame) -> DataFrame:
    window_customer = Window.partitionBy("customer_id").orderBy(col("order_date"))

    orders_enriched = (
        orders
        .filter(col("order_status") == "COMPLETED")
        .withColumn("order_rank",   rank().over(window_customer))
        .withColumn("prev_order",   lag("order_date", 1).over(window_customer))
        .withColumn("days_between", datediff(col("order_date"), col("prev_order")))
    )

    rfm = (
        orders_enriched
        .groupBy("customer_id")
        .agg(
            _max("order_date")         .alias("last_order_date"),
            count("order_id")          .alias("frequency"),
            _sum("amount")             .alias("lifetime_value"),
            avg("amount")              .alias("avg_order_value"),
            avg("days_between")        .alias("avg_days_between_orders"),
            _min("order_date")         .alias("first_order_date"),
        )
        .withColumn("lifetime_value",          _round(col("lifetime_value"), 2))
        .withColumn("avg_order_value",         _round(col("avg_order_value"), 2))
        .withColumn("avg_days_between_orders", _round(col("avg_days_between_orders"), 1))
        # Segment customers by LTV
        .withColumn("customer_segment",
            when(col("lifetime_value") >= 10000, "VIP")
            .when(col("lifetime_value") >= 2500,  "High Value")
            .when(col("lifetime_value") >= 500,   "Mid Value")
            .otherwise("Low Value")
        )
    )

    return (
        customers.alias("c")
        .join(rfm.alias("r"), "customer_id", "left")
        .select(
            "c.customer_id", "c.customer_name", "c.email",
            "c.country_code", "c.signup_date",
            "r.last_order_date", "r.first_order_date",
            "r.frequency", "r.lifetime_value",
            "r.avg_order_value", "r.avg_days_between_orders",
            "r.customer_segment",
        )
        .withColumn("_gold_timestamp", current_timestamp())
    )

# ---------------------------------------------------------------------------
# Gold model 3 — Product performance
# ---------------------------------------------------------------------------
def build_product_performance(orders: DataFrame) -> DataFrame:
    window_rank = Window.partitionBy("sale_month").orderBy(col("gross_revenue").desc())
    return (
        orders
        .filter(col("order_status") == "COMPLETED")
        .withColumn("sale_month", date_trunc("month", col("order_date")))
        .groupBy("sale_month", "product_id", "product_name", "product_category")
        .agg(
            count("order_id")        .alias("orders"),
            _sum("quantity")         .alias("units_sold"),
            _sum("amount")           .alias("gross_revenue"),
            avg("amount")            .alias("avg_selling_price"),
        )
        .withColumn("gross_revenue",     _round(col("gross_revenue"), 2))
        .withColumn("avg_selling_price", _round(col("avg_selling_price"), 2))
        .withColumn("revenue_rank_monthly", dense_rank().over(window_rank))
        .withColumn("_gold_timestamp", current_timestamp())
    )

# ---------------------------------------------------------------------------
# Gold model 4 — Cohort retention
# ---------------------------------------------------------------------------
def build_cohort_retention(orders: DataFrame) -> DataFrame:
    cohort_window = Window.partitionBy("customer_id").orderBy("order_month")

    cohorted = (
        orders
        .filter(col("order_status") == "COMPLETED")
        .withColumn("order_month",  date_trunc("month", col("order_date")))
        .groupBy("customer_id", "order_month").agg(count("order_id").alias("orders"))
        .withColumn("cohort_month",  _min("order_month").over(Window.partitionBy("customer_id")))
        .withColumn("period_number", (
            (year(col("order_month"))  - year(col("cohort_month"))) * 12 +
            (month(col("order_month")) - month(col("cohort_month")))
        ))
    )

    cohort_sizes = (
        cohorted.filter(col("period_number") == 0)
        .groupBy("cohort_month")
        .agg(countDistinct("customer_id").alias("cohort_size"))
    )

    return (
        cohorted
        .groupBy("cohort_month", "period_number")
        .agg(countDistinct("customer_id").alias("active_customers"))
        .join(cohort_sizes, "cohort_month")
        .withColumn("retention_rate",
            _round(col("active_customers") / col("cohort_size") * 100, 2))
        .withColumn("_gold_timestamp", current_timestamp())
        .orderBy("cohort_month", "period_number")
    )

# ---------------------------------------------------------------------------
# Persist Gold — overwrite full refresh (idempotent batch)
# ---------------------------------------------------------------------------
def write_gold(df: DataFrame, path: str, table: str,
               partition_col: str = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING DELTA LOCATION '{path}'")
    # Collect stats for BI query optimisation
    spark.sql(f"ANALYZE TABLE {table} COMPUTE STATISTICS FOR ALL COLUMNS")
    logger.info(f"Written and analysed: {table} ({df.count():,} rows)")

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def run():
    logger.info("=== GOLD LAYER — Starting ===")

    orders    = read_silver_orders()
    customers = read_silver_customers()

    daily_sales   = build_daily_sales(orders)
    customer_360  = build_customer_360(orders, customers)
    product_perf  = build_product_performance(orders)
    cohort        = build_cohort_retention(orders)

    write_gold(daily_sales,  GOLD_PATHS["daily_sales"],         GOLD_TABLES["daily_sales"],         "sale_date")
    write_gold(customer_360, GOLD_PATHS["customer_360"],        GOLD_TABLES["customer_360"])
    write_gold(product_perf, GOLD_PATHS["product_performance"], GOLD_TABLES["product_performance"], "sale_month")
    write_gold(cohort,       GOLD_PATHS["cohort_retention"],    GOLD_TABLES["cohort_retention"])

    logger.info("=== GOLD LAYER — Complete ===")

if __name__ == "__main__":
    run()
