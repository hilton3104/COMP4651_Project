""" This file reads the cleaned parquet (not the csv file) & aggregates sales table into three tables:
    1. agg_daily_hour_country
    2. agg_month_country
    3. agg_month_country_product

    If anything changed on the spark_clean.py file, rerun it to update data/sales and data/returns.
    If anything changed on the spark_agg.py file, rerun it to update data/agg_*.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SALES_PATH = "data/sales"
RETURNS_PATH = "data/returns"

spark = (
    SparkSession.builder.appName("OnlineRetailAgg")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "16")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

sales = spark.read.parquet(SALES_PATH)
returns = spark.read.parquet(RETURNS_PATH)

# =========================================================================
# 1. month x country
# =========================================================================
monthly = sales.groupBy("year_month", "country").agg(
    F.sum("revenue").cast("decimal(18,2)").alias("revenue"),
    F.sum("quantity").cast("bigint").alias("units"),
    F.countDistinct("invoice_no").alias("orders"),
    F.countDistinct("customer_id").alias("customers"),
)

print("monthly rows:", monthly.count())
monthly.agg(F.sum("revenue").alias("total_revenue")).show(truncate=False)
monthly.orderBy(F.asc("year_month"), F.desc("revenue")).show(10, truncate=False)

# Store it to data/agg_month_country
monthly.coalesce(1).write.mode("overwrite").parquet("data/agg_month_country")

# =========================================================================
# 2. date x hour x country
#
# Sales and returns are aggregated separately and joined with a full outer
# join, so a bucket that only has returns (revenue = 0) is kept. That matters
# for the return-rate charts.
# =========================================================================
keys = ["date_key", "year_month", "day_of_week", "day_name", "hour", "country"]

sales_daily = sales.groupBy(*keys).agg(
    F.sum("revenue").cast("decimal(18,2)").alias("revenue"),
    F.sum("quantity").cast("bigint").alias("units"),
    F.countDistinct("invoice_no").alias("orders"),
)

returns_daily = returns.groupBy(*keys).agg(
    F.sum("return_value").cast("decimal(18,2)").alias("return_value"),
    F.sum(-F.col("quantity")).cast("bigint").alias("return_units"),
    F.countDistinct("invoice_no").alias("return_orders"),
)

zero_dec = F.lit(0).cast("decimal(18,2)")
zero_int = F.lit(0).cast("bigint")

daily = (
    sales_daily.join(returns_daily, on=keys, how="full_outer")
    .select(
        *keys,
        F.coalesce(F.col("revenue"), zero_dec).alias("revenue"),
        F.coalesce(F.col("units"), zero_int).alias("units"),
        F.coalesce(F.col("orders"), zero_int).alias("orders"),
        F.coalesce(F.col("return_value"), zero_dec).alias("return_value"),
        F.coalesce(F.col("return_units"), zero_int).alias("return_units"),
        F.coalesce(F.col("return_orders"), zero_int).alias("return_orders"),
    )
    .orderBy("date_key", "hour", "country")
)

print("daily rows:", daily.count())
daily.agg(
    F.sum("revenue").alias("total_revenue"),
    F.sum("return_value").alias("total_return_value"),
    F.sum("orders").alias("sum_orders"),
    F.sum("return_orders").alias("sum_return_orders"),
).show(truncate=False)

daily.coalesce(1).write.mode("overwrite").parquet("data/agg_daily_hour_country")

# =========================================================================
# 3. month x country x product
#
# Special codes (POST, DOT, M, AMAZONFEE ...) are excluded here because they
# are fees, not products. They stay in `sales` and in the revenue KPIs, so the
# total of this table is 10,246,820.87, not 10,631,048.74.
# =========================================================================
product = (
    sales.filter(~F.col("is_special_code"))
    .groupBy("year_month", "country", "stock_code")
    .agg(
        F.first("description", ignorenulls=True).alias("description"),
        F.sum("revenue").cast("decimal(18,2)").alias("revenue"),
        F.sum("quantity").cast("bigint").alias("units"),
        F.count(F.lit(1)).cast("bigint").alias("lines"),
        # distinct invoices that contain this product; NOT additive across
        # products (one invoice can contain several products).
        F.countDistinct("invoice_no").alias("orders"),
    )
)

print("product rows:", product.count())
product.agg(F.sum("revenue").alias("product_revenue")).show(truncate=False)
product.orderBy(F.desc("revenue")).show(10, truncate=False)

product.coalesce(1).write.mode("overwrite").parquet("data/agg_month_country_product")

# ----- read back and verify -----
for name, path, measure, expected in [
    ("agg_month_country", "data/agg_month_country", "revenue", "10631048.74"),
    ("agg_daily_hour_country", "data/agg_daily_hour_country", "revenue", "10631048.74"),
    ("agg_month_country_product", "data/agg_month_country_product", "revenue", "10246820.87"),
]:
    df = spark.read.parquet(path)
    value = df.agg(F.sum(measure)).first()[0]
    print(f"{name}: rows={df.count():,} {measure}={value} expected={expected}")

spark.stop()
