#!/usr/bin/env python3
"""E4: DuckDB latency for the same three queries, measured in-process.

Defaults (2 threads, 2 GB, materialised tables) match the reported setup.
Latency here is engine time only, so it excludes network cost.

    python bench/serving/duckdb_query_time.py --runs 200 --outdir bench/results

Writes latency_raw_duckdb.csv and latency_summary_duckdb.csv into --outdir.
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import resource
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

# Same three queries as the Doris script, same table names. The parquet path
# is resolved at runtime from --parquet-dir + the table name.
WORKLOADS = {
    "monthly_revenue": {
        "table": "agg_month_country",
        "sql": (
            "SELECT year_month, SUM(revenue) AS revenue "
            "FROM agg_month_country GROUP BY year_month ORDER BY year_month"
        ),
    },
    "hour_weekday": {
        "table": "agg_daily_hour_country",
        "sql": (
            "SELECT day_of_week, hour, SUM(units) AS units "
            "FROM agg_daily_hour_country GROUP BY day_of_week, hour"
        ),
    },
    "product_top20": {
        "table": "agg_month_country_product",
        "sql": (
            "SELECT stock_code, description, SUM(revenue) AS revenue "
            "FROM agg_month_country_product "
            "GROUP BY stock_code, description ORDER BY revenue DESC LIMIT 20"
        ),
    },
}


def percentile(values, pct):
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(pct / 100 * len(ordered)) - 1))
    return ordered[index]


def peak_rss_mib():
    """High-water RSS of this process (ru_maxrss is KiB on Linux, bytes on macOS)."""
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(usage / 2 ** 20, 1) if sys.platform == "darwin" else round(usage / 2 ** 10, 1)


def run_query(cur, sql):
    started = time.perf_counter()
    cur.execute(sql)
    rows = len(cur.fetchall())
    return (time.perf_counter() - started) * 1000, rows


def bench(cur, sql, runs, warmup):
    for _ in range(warmup):
        run_query(cur, sql)

    times, rows = [], 0
    for _ in range(runs):
        ms, rows = run_query(cur, sql)
        times.append(ms)
    return times, rows


def _exec(cur, sql):
    cur.execute(sql)
    return len(cur.fetchall())


def parallel_round(pool, cursors, sqls):
    started = time.perf_counter()
    futures = [pool.submit(_exec, cursors[i], sqls[i]) for i in range(len(sqls))]
    rows = sum(f.result() for f in futures)
    return (time.perf_counter() - started) * 1000, rows


def bench_parallel(cursors, sqls, runs, warmup):
    with ThreadPoolExecutor(max_workers=len(sqls)) as pool:
        for _ in range(warmup):
            parallel_round(pool, cursors, sqls)

        times, rows = [], 0
        for _ in range(runs):
            ms, rows = parallel_round(pool, cursors, sqls)
            times.append(ms)
        return times, rows


def summarize(times):
    return {
        "runs": len(times),
        "min_ms": round(min(times), 3),
        "p50_ms": round(statistics.median(times), 3),
        "p95_ms": round(percentile(times, 95), 3),
        "max_ms": round(max(times), 3),
        "mean_ms": round(statistics.mean(times), 3),
    }


def parquet_files(root, table):
    """All real parquet parts of one agg table, uuid-agnostic."""
    directory = Path(root) / table
    if not directory.is_dir():
        raise SystemExit(
            f"missing directory: {directory}\n"
            f"  expected <parquet-dir>/{table}/*.parquet -- run spark_agg.py first, "
            f"or pass --parquet-dir <dir> (default 'data')"
        )
    files = sorted(
        p for p in directory.iterdir()
        if p.is_file()
        and p.suffix == ".parquet"
        and not p.name.startswith(".")       # ._x, .part-...crc
        and not p.name.startswith("_")       # _SUCCESS
    )
    if not files:
        raise SystemExit(f"no parquet files in {directory}")
    return files


def setup_storage(con, parquet_dir, materialize):
    resolved = {}
    for spec in WORKLOADS.values():
        files = parquet_files(parquet_dir, spec["table"])
        resolved[spec["table"]] = files
        table = spec["table"]
        path_sql = ", ".join("'" + str(p).replace("'", "''") + "'" for p in files)
        kind = "TABLE" if materialize else "VIEW"
        con.execute(
            f"CREATE OR REPLACE {kind} {table} AS "
            f"SELECT * FROM read_parquet([{path_sql}])"
        )
    return resolved


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--parquet-dir", default="data",
                        help="parent dir holding <table>/*.parquet (default: data)")
    parser.add_argument("--db", default=":memory:",
                        help="path to a .duckdb file, or :memory: (default)")
    parser.add_argument("--materialize", action="store_true", default=True,
                        help="copy parquet into native DuckDB tables (default: on)")
    parser.add_argument("--no-materialize", dest="materialize", action="store_false",
                        help="query the parquet files directly instead of native tables")
    parser.add_argument("--threads", type=int, default=2,
                        help="DuckDB worker threads (default: 2, matches the report)")
    parser.add_argument("--memory-limit", default="2GB",
                        help="DuckDB memory limit (default: 2GB, matches the report)")
    parser.add_argument("--runs", type=int, default=500)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--outdir", default="bench")
    args = parser.parse_args()

    if args.runs < 1:
        parser.error("--runs must be >= 1")
    if args.warmup < 0:
        parser.error("--warmup must be >= 0")
    if args.threads < 1:
        parser.error("--threads must be >= 1")

    os.makedirs(args.outdir, exist_ok=True)

    con = duckdb.connect(args.db)
    con.execute(f"SET threads = {args.threads}")
    con.execute(f"SET memory_limit = '{args.memory_limit}'")
    resolved = setup_storage(con, args.parquet_dir, args.materialize)

    threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
    mem = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    print(f"duckdb {duckdb.__version__} | db={args.db} | "
          f"storage={'table' if args.materialize else 'parquet-view'} | "
          f"threads={threads} | memory_limit={mem}")
    for table, files in resolved.items():
        names = ", ".join(f.name for f in files)
        print(f"  {table:26s} <- {names}")
    print()

    sqls = [spec["sql"] for spec in WORKLOADS.values()]
    # One connection per worker: DuckDB connections are not thread-safe.
    # con.cursor() hands back a new connection onto the same database.
    workers = [con.cursor() for _ in sqls]

    summary_rows, raw_rows = [], []

    def record(workload, times, rows, cpu_ms, mem_mib):
        s = summarize(times)
        s.update({"workload": workload, "rows": rows})
        s.update({"cpu_ms_per_query": cpu_ms, "proc_mem_mib": mem_mib})
        summary_rows.append(s)
        raw_rows.extend(
            {"workload": workload, "run": i, "ms": round(ms, 3), "rows": rows}
            for i, ms in enumerate(times)
        )
        print(f"{workload:20s} {rows:5d} {s['p50_ms']:7.1f}ms "
              f"{s['p95_ms']:7.1f}ms {s['max_ms']:7.1f}ms "
              f"{cpu_ms:7.2f} {mem_mib:8.0f}")

    try:
        print(f"{'workload':20s} {'rows':>5s} {'p50':>8s} {'p95':>8s} {'max':>8s} "
              f"{'cpu/q':>7s} {'mem':>8s}")

        for i, (name, spec) in enumerate(WORKLOADS.items()):
            cpu0 = time.process_time()
            times, rows = bench(workers[i], spec["sql"], args.runs, args.warmup)
            cpu_ms = round((time.process_time() - cpu0) * 1000 / len(times), 3)
            record(name, times, rows, cpu_ms, peak_rss_mib())

        cpu0 = time.process_time()
        times, rows = bench_parallel(workers, sqls, args.runs, args.warmup)
        cpu_ms = round((time.process_time() - cpu0) * 1000 / (len(sqls) * len(times)), 3)
        record("dashboard_parallel", times, rows, cpu_ms, peak_rss_mib())
    finally:
        for w in workers:
            w.close()
        con.close()

    summary_path = os.path.join(args.outdir, "latency_summary_duckdb.csv")
    raw_path = os.path.join(args.outdir, "latency_raw_duckdb.csv")
    with open(summary_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=[
            "workload", "rows", "runs",
            "min_ms", "p50_ms", "p95_ms", "max_ms", "mean_ms",
            "cpu_ms_per_query", "proc_mem_mib",
        ])
        writer.writeheader()
        writer.writerows(summary_rows)
    with open(raw_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["workload", "run", "ms", "rows"])
        writer.writeheader()
        writer.writerows(raw_rows)

    print(f"\nsummary -> {summary_path}")
    print(f"raw     -> {raw_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
