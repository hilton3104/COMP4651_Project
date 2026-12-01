import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from memwatch import PeakRSS, find_jvm_pid

SALES_PATH = os.environ.get("SALES_PATH", "data/sales")
MASTER = os.environ.get("SPARK_MASTER", "local[*]")
FACTOR = int(os.environ.get("FACTOR", "1"))
PARTITIONS = os.environ.get("SHUFFLE_PARTITIONS", "16")
EVENTLOG_DIR = os.environ.get("SPARK_EVENTLOG_DIR", "")
if EVENTLOG_DIR:
    os.makedirs(EVENTLOG_DIR, exist_ok=True)

t0 = time.perf_counter()
spark = (
    SparkSession.builder.appName("agg-probe")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", PARTITIONS)
    .config("spark.eventLog.enabled", "true" if EVENTLOG_DIR else "false")
    .config("spark.eventLog.dir", EVENTLOG_DIR or "/tmp/spark-events")
    .master(MASTER)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
t_ready = time.perf_counter()

jvm_pid = find_jvm_pid()
watch = PeakRSS(jvm_pid).start() if jvm_pid else None

sales = spark.read.parquet(SALES_PATH).select(
    "year_month", "country", "revenue", "quantity", "invoice_no", "customer_id"
)

if FACTOR > 1:
    base = sales
    for _ in range(FACTOR - 1):
        sales = sales.unionAll(base)

monthly = sales.groupBy("year_month", "country").agg(
    F.sum("revenue").cast("decimal(18,2)").alias("revenue"),
    F.sum("quantity").cast("bigint").alias("units"),
    F.countDistinct("invoice_no").alias("orders"),
    F.countDistinct("customer_id").alias("customers"),
)
stats = monthly.agg(
    F.count(F.lit(1)).alias("rows"),
    F.sum("revenue").alias("revenue"),
).first()
rows = stats["rows"]
revenue = stats["revenue"]
t_end = time.perf_counter()

peak_mb = watch.stop() if watch else None

print(json.dumps({
    "engine": "spark",
    "cores": MASTER,
    "factor": FACTOR,
    "startup_s": round(t_ready - t0, 3),
    "data_s": round(t_end - t_ready, 3),
    "peak_mem_mb": peak_mb,
    "rows_out": int(rows),
    "revenue": str(revenue),
}))

spark.stop()
