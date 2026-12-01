# This file only print out information about the online retail dataset


from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CSV_PATH = "online_retail.csv"

spark = (
    SparkSession.builder.appName("OnlineRetailProfile")
    .config("spark.sql.session.timeZone", "UTC")
    .master("local[*]")     # Use all CPU cores
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = spark.read.csv(CSV_PATH, header=True, inferSchema=False)

df = (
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
    .cache()
)

total = df.count()
dedup = df.dropDuplicates().cache()
dedup_count = dedup.count()

print("=== rows ===")
print(f"raw            {total:,}")
print(f"after dedupe   {dedup_count:,}")
print(f"duplicates     {total - dedup_count:,}")


# Calculate numbers of nulls of each column
print("\n=== nulls ===")
df.select(
    [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
).show(truncate=False)


# Show the smallest and largest time of the dataset
print("\n=== time ===")
df.agg(
    F.date_format(F.min("invoice_ts"), "yyyy-MM-dd HH:mm:ss").alias("first"),
    F.date_format(F.max("invoice_ts"), "yyyy-MM-dd HH:mm:ss").alias("last"),
    F.countDistinct(F.to_date("invoice_ts")).alias("trading_days"),
).show(truncate=False)


# Show the numbers of invoices of each country
print("\n=== countries ===")
df.groupBy("country").count().orderBy(F.desc("count")).show(40, truncate=False)


# Show the numbers of uniqle invoices and customers
print("\n=== keys ===")
df.agg(
    F.countDistinct("invoice_no").alias("invoices"),
    F.countDistinct("customer_id").alias("customers"),
).show(truncate=False)


# Show the numbers of rows of data that quantity and price <= 0
print("\n=== invalid quantities / prices ===")
q = F.col("quantity") <= 0
p = F.col("unit_price") <= 0
df.agg(
    F.sum(q.cast("int")).alias("qty_le_0"),
    F.sum(p.cast("int")).alias("price_le_0"),
    F.sum((q & p).cast("int")).alias("both"),
    F.sum((q | p).cast("int")).alias("either"),
).show(truncate=False)


# Show the numbers of rows of different prefix (including 5, C, A)
print("\n=== invoice prefixes ===")
df.withColumn("prefix", F.substring("invoice_no", 1, 1)).groupBy("prefix").count().orderBy(
    F.desc("count")
).show(truncate=False)


# Show the details of some special stockcodes
print("\n=== special stock codes ===")
special = df.filter(~F.col("stock_code").rlike(r"^\d"))
special.groupBy("stock_code").agg(
    F.count("*").alias("rows"),
    F.sum("quantity").alias("units"),
    F.sum(F.col("quantity") * F.col("unit_price")).alias("net_value"),
    F.first("description").alias("example"),
).orderBy(F.desc("rows")).show(30, truncate=False)


# Show numbers of the returns record
print("\n=== returns (quantity < 0) ===")
returns = dedup.filter(F.col("quantity") < 0)
returns.agg(
    F.count("*").alias("rows"),
    F.countDistinct("invoice_no").alias("credit_notes"),
    F.sum(-F.col("quantity")).alias("units"),
    F.sum(-F.col("quantity") * F.col("unit_price")).alias("value"),
).show(truncate=False)

spark.stop()
