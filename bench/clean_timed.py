import json
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

t_after_imports = time.perf_counter()

# Building a spark session
spark = (
    SparkSession.builder.appName("OnlineRetailClean")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "16")
    .master("local[*]")
    .getOrCreate()
)

t_session_ready = time.perf_counter()

spark.sparkContext.setLogLevel("WARN")

# Path of input data and output data
CSV_PATH = "online_retail.csv"
SALES_PATH = "data/sales"
RETURNS_PATH = "data/returns"

DAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

SALES_COLUMNS = [
    "invoice_no",
    "line_id",
    "stock_code",
    "description",
    "quantity",
    "unit_price",
    "invoice_ts",
    "revenue",
    "customer_id",
    "is_guest",
    "country",
    "is_special_code",
    "date_key",
    "year_month",
    "hour",
    "day_of_week",
    "day_name",
]

RETURNS_COLUMNS = [
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "unit_price",
    "invoice_ts",
    "customer_id",
    "country",
    "return_value",
    "date_key",
    "year_month",
    "hour",
    "day_of_week",
    "day_name",
]

# Read the csv file
raw = spark.read.csv(CSV_PATH, header=True, inferSchema=False)
raw_count = raw.count()

# ----- 1. type casting -----
typed = (
    raw.withColumn("invoice_no", F.trim("InvoiceNo"))
    .withColumn("stock_code", F.upper(F.trim("StockCode")))
    .withColumn("description", F.nullif(F.trim("Description"), F.lit("")))
    .withColumn("quantity", F.col("Quantity").cast("int"))
    .withColumn("unit_price", F.col("UnitPrice").cast("decimal(10,2)"))
    .withColumn("invoice_ts", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss"))
    .withColumn(
        "customer_id",
        F.col("CustomerID").cast("double").cast("long").cast("string"),
    )
    .withColumn("country", F.trim("Country"))
    .select(
        "invoice_no",
        "stock_code",
        "description",
        "quantity",
        "unit_price",
        "invoice_ts",
        "customer_id",
        "country",
    )
)

# ----- 2. deduplicate once, reuse for sales and returns -----
dedup = typed.dropDuplicates().cache()
dedup.count()  # materialise the cache

# ----- 3. shared dimensions and flags -----
base = (
    dedup.withColumn("date_key", F.to_date("invoice_ts"))
    .withColumn("year_month", F.date_format("invoice_ts", "yyyy-MM"))
    .withColumn("hour", F.hour("invoice_ts"))
    # Spark dayofweek: 1 = Sunday .. 7 = Saturday. Convert to ISO: 1 = Monday.
    .withColumn("day_of_week", ((F.dayofweek("invoice_ts") + 5) % 7 + 1))
    .withColumn(
        "day_name",
        F.element_at(
            F.array(*[F.lit(name) for name in DAY_NAMES]),
            F.col("day_of_week"),
        ),
    )
    .withColumn("is_guest", F.col("customer_id").isNull())
    # Real products start with a digit; fees, postage, discounts and manual
    # adjustments start with a letter (POST, DOT, M, AMAZONFEE ...).
    .withColumn("is_special_code", ~F.col("stock_code").rlike(r"^\d"))
)

# ----- 4. sales and returns -----
sales = (
    base.filter(F.col("quantity") > 0)
    .filter(F.col("unit_price") > 0)
    .filter(~F.col("invoice_no").rlike("^[CA]"))
    .withColumn(
        "revenue",
        (F.col("quantity") * F.col("unit_price")).cast("decimal(18,2)"),
    )
    .withColumn("line_id", F.monotonically_increasing_id())
    .select(*SALES_COLUMNS)
    .cache()
)

returns = (
    base.filter(F.col("quantity") < 0)
    .withColumn(
        "return_value",
        (-F.col("quantity") * F.col("unit_price")).cast("decimal(18,2)"),
    )
    .select(*RETURNS_COLUMNS)
)

# ----- 5. audit -----
sales_stats = sales.agg(
    F.sum("revenue").alias("revenue"),
    F.sum("quantity").alias("units"),
    F.countDistinct("invoice_no").alias("orders"),
    F.countDistinct("customer_id").alias("customers"),
).first()

return_value = returns.agg(F.sum("return_value")).first()[0]

print("=== audit ===")
print(f"raw rows       {raw_count:,}")
print(f"after dedupe   {dedup.count():,}")
print(f"sales rows     {sales.count():,}")
print(f"returns rows   {returns.count():,}")
print(f"revenue        {sales_stats['revenue']}")
print(f"units          {sales_stats['units']:,}")
print(f"orders         {sales_stats['orders']:,}")
print(f"customers      {sales_stats['customers']:,}")
print(f"return value   {return_value}")

# ----- 6. write to data folder -----
sales.coalesce(8).write.mode("overwrite").parquet(SALES_PATH)     # Seperate into 8 portions
returns.coalesce(4).write.mode("overwrite").parquet(RETURNS_PATH)     # Seperate into 4 portions

# ----- 7. check the parquet work correctly -----
check = spark.read.parquet(SALES_PATH)
print(
    "read back      rows",
    f"{check.count():,}",
    "revenue",
    check.agg(F.sum("revenue")).first()[0],
)


t_end = time.perf_counter()

print(json.dumps({
    "startup_s": round(t_session_ready - t_after_imports, 3),
    "data_s": round(t_end - t_session_ready, 3),
}))


# Stop the spark session
spark.stop()
