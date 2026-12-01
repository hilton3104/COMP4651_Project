#!/usr/bin/env python3
"""E5: pre-aggregated tables (A) vs aggregating the detail table inside Doris (B).

Both paths answer the same three dashboard queries, so the only difference is
*where* the aggregation happens. Requires Doris to be running and loaded:

    docker compose up -d
    bash doris/load_to_doris.sh

Outputs (default --outdir bench/results):
    e5_raw.csv      one row per query execution
    e5_summary.csv  p50/p95/min/max per workload and path
"""

import argparse
import csv
import math
import os
import statistics
import time

import pymysql

# name, SQL on the agg tables, SQL on the detail table, correctness mode
WORKLOADS = [
    (
        "monthly_revenue",
        "SELECT year_month, SUM(revenue) AS revenue FROM agg_month_country "
        "GROUP BY year_month ORDER BY year_month",
        "SELECT year_month, SUM(revenue) AS revenue FROM sales "
        "GROUP BY year_month ORDER BY year_month",
        "sum:revenue",
    ),
    (
        "hour_weekday",
        "SELECT day_of_week, hour, SUM(units) AS units FROM agg_daily_hour_country "
        "GROUP BY day_of_week, hour",
        "SELECT day_of_week, hour, SUM(quantity) AS units FROM sales "
        "GROUP BY day_of_week, hour",
        "sum:units",
    ),
    (
        "product_top20",
        "SELECT stock_code, MAX(description) AS description, SUM(revenue) AS revenue "
        "FROM agg_month_country_product GROUP BY stock_code "
        "ORDER BY revenue DESC LIMIT 20",
        "SELECT stock_code, MAX(description) AS description, SUM(revenue) AS revenue "
        "FROM sales WHERE NOT is_special_code GROUP BY stock_code "
        "ORDER BY revenue DESC LIMIT 20",
        "list:stock_code,revenue",
    ),
]

PATHS = [("A_agg_tables", 1), ("B_detail", 2)]


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    k = (len(ordered) - 1) * pct / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    if lo == hi:
        return ordered[int(k)]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def connect(args):
    return pymysql.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
        autocommit=True,
        read_timeout=600,
    )


def run_once(cursor, sql):
    started = time.perf_counter()
    cursor.execute(sql)
    rows = cursor.fetchall()
    return (time.perf_counter() - started) * 1000, rows


def check(kind, rows):
    """Compare results between the two paths.

    sum:*   compares the summed measure (column order may differ)
    list:*  compares the ordered list of (key, measure) rounded to cents
    """
    mode, _ = kind.split(":", 1)
    if mode == "sum":
        return round(sum(float(r[-1]) for r in rows), 2)
    return [(r[0], round(float(r[-1]), 2)) for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9030)
    ap.add_argument("--user", default="root")
    ap.add_argument("--password", default="")
    ap.add_argument("--database", default="retail")
    ap.add_argument("--runs", type=int, default=200)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--outdir", default="bench/results")
    args = ap.parse_args()

    os.makedirs(args.outdir, exist_ok=True)
    conn = connect(args)
    cursor = conn.cursor()

    print("source table sizes")
    sizes = {}
    for table in ("sales", "agg_month_country", "agg_daily_hour_country",
                  "agg_month_country_product"):
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        sizes[table] = int(cursor.fetchone()[0])
        print(f"  {table:28} {sizes[table]:>8,} rows")

    raw_rows, summary_rows, verdicts = [], [], []
    for name, sql_agg, sql_detail, kind in WORKLOADS:
        results = {}
        for path, sql in (("A_agg_tables", sql_agg), ("B_detail", sql_detail)):
            for _ in range(args.warmup):
                run_once(cursor, sql)
            samples, rows_returned, value = [], 0, None
            for i in range(args.runs):
                ms, rows = run_once(cursor, sql)
                samples.append(ms)
                rows_returned = len(rows)
                if value is None:
                    value = check(kind, rows)
                raw_rows.append({
                    "workload": name, "path": path, "run": i + 1,
                    "ms": round(ms, 3), "rows_returned": rows_returned,
                })
            results[path] = value
            summary_rows.append({
                "workload": name,
                "path": path,
                "runs": len(samples),
                "p50_ms": round(percentile(samples, 50), 3),
                "p95_ms": round(percentile(samples, 95), 3),
                "min_ms": round(min(samples), 3),
                "max_ms": round(max(samples), 3),
                "mean_ms": round(statistics.fmean(samples), 3),
                "rows_returned": rows_returned,
            })
        ok = results["A_agg_tables"] == results["B_detail"]
        verdicts.append((name, ok, results["A_agg_tables"], results["B_detail"]))

    raw_path = os.path.join(args.outdir, "e5_raw.csv")
    with open(raw_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=["workload", "path", "run", "ms",
                                                "rows_returned"])
        writer.writeheader()
        writer.writerows(raw_rows)

    summary_path = os.path.join(args.outdir, "e5_summary.csv")
    with open(summary_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=["workload", "path", "runs", "p50_ms",
                                                "p95_ms", "min_ms", "max_ms",
                                                "mean_ms", "rows_returned"])
        writer.writeheader()
        writer.writerows(summary_rows)

    print("\nworkload                 A p50   B p50    ratio   A p95   B p95")
    by_key = {(r["workload"], r["path"]): r for r in summary_rows}
    for name, _, _, _ in WORKLOADS:
        a, b = by_key[(name, "A_agg_tables")], by_key[(name, "B_detail")]
        print(f"{name:22} {a['p50_ms']:8.2f} {b['p50_ms']:8.2f} "
              f"{b['p50_ms'] / a['p50_ms']:7.1f}x {a['p95_ms']:7.2f} {b['p95_ms']:7.2f}")

    print("\ncorrectness (A vs B)")
    all_ok = True
    for name, ok, va, vb in verdicts:
        all_ok &= ok
        print(f"  {name:22} {'PASS' if ok else 'FAIL'}  A={va} B={vb}")

    print(f"\nraw:     {raw_path}")
    print(f"summary: {summary_path}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
