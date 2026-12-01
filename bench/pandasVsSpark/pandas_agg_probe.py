import json
import os
import resource
import sys
import time

for var in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ.setdefault(var, "1")

import pandas as pd
import pyarrow as pa

from memwatch import PeakRSS

pa.set_cpu_count(1)   # keep the baseline single-threaded, including decode

SALES_PATH = os.environ.get("SALES_PATH", "data/sales")
FACTOR = int(os.environ.get("FACTOR", "1"))
COLS = ["year_month", "country", "revenue", "quantity", "invoice_no", "customer_id"]

t0 = time.perf_counter()
watch = PeakRSS().start()

sales = pd.read_parquet(SALES_PATH, columns=COLS)
sales["revenue"] = sales["revenue"].astype("float64")
sales["quantity"] = sales["quantity"].astype("int64")
if FACTOR > 1:
    sales = pd.concat([sales] * FACTOR, ignore_index=True)
t_read = time.perf_counter()

monthly = (
    sales.groupby(["year_month", "country"], sort=False)
    .agg(
        revenue=("revenue", "sum"),
        units=("quantity", "sum"),
        orders=("invoice_no", "nunique"),
        customers=("customer_id", "nunique"),
    )
    .reset_index()
)
t_end = time.perf_counter()

peak_mb = watch.stop()
exact = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
exact_mb = exact / 2**20 if sys.platform == "darwin" else exact / 1024

print(json.dumps({
    "engine": "pandas",
    "cores": 1,
    "factor": FACTOR,
    "read_s": round(t_read - t0, 3),
    "data_s": round(t_end - t0, 3),
    "peak_mem_mb": peak_mb,
    "peak_exact_mb": round(exact_mb, 1),
    "rows_out": int(len(monthly)),
    "revenue": round(float(monthly["revenue"].sum()), 2),
}))
