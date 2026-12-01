#!/usr/bin/env python3
"""E4: Doris latency for the three dashboard queries.

Measures execute() + fetchall() over the MySQL protocol - what a client sees,
including the wire round trip. Also records per-query CPU and container memory
from cgroup v2.

    python bench/serving/doris_query_time.py --runs 200 --outdir bench/results

Writes latency_raw_doris.csv and latency_summary_doris.csv into --outdir.
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import re
import statistics
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import pymysql

# The SQL Superset generates for the three dashboard charts.
WORKLOADS = {
    "monthly_revenue": (
        "SELECT year_month, SUM(revenue) AS revenue "
        "FROM agg_month_country GROUP BY year_month ORDER BY year_month"
    ),
    "hour_weekday": (
        "SELECT day_of_week, hour, SUM(units) AS units "
        "FROM agg_daily_hour_country GROUP BY day_of_week, hour"
    ),
    "product_top20": (
        "SELECT stock_code, description, SUM(revenue) AS revenue "
        "FROM agg_month_country_product "
        "GROUP BY stock_code, description ORDER BY revenue DESC LIMIT 20"
    ),
}

TABLET_RE = re.compile(r"tablet:\s*(\d+)")
BACKEND_RE = re.compile(r"backendId=(\d+)")
FROM_RE = re.compile(r"\bFROM\s+([A-Za-z_][\w]*)", re.IGNORECASE)


def percentile(values, pct):
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(pct / 100 * len(ordered)) - 1))
    return ordered[index]


def run_query(cursor, sql):
    started = time.perf_counter()
    cursor.execute(sql)
    rows = len(cursor.fetchall())
    return (time.perf_counter() - started) * 1000, rows


def bench(cursor, sql, runs, warmup):
    
    times, rows = [], 0
    try:
        for _ in range(warmup):
            run_query(cursor, sql)

        for _ in range(runs):
            ms, rows = run_query(cursor, sql)
            times.append(ms)
    except pymysql.err.MySQLError as exc:
        return times, rows, exc
    return times, rows, None


def _exec(cursor, sql):
    cursor.execute(sql)
    return len(cursor.fetchall())


def parallel_round(pool, cursors, sqls):
    started = time.perf_counter()
    futures = [pool.submit(_exec, cursors[i], sqls[i]) for i in range(len(sqls))]
    rows = sum(f.result() for f in futures)
    return (time.perf_counter() - started) * 1000, rows


def bench_parallel(cursors, sqls, runs, warmup):
    times, rows, error = [], 0, None
    with ThreadPoolExecutor(max_workers=len(sqls)) as pool:
        try:
            for _ in range(warmup):
                parallel_round(pool, cursors, sqls)

            for _ in range(runs):
                ms, rows = parallel_round(pool, cursors, sqls)
                times.append(ms)
        except pymysql.err.MySQLError as exc:
            error = exc
    return times, rows, error


def summarize(times):
    return {
        "runs": len(times),
        "min_ms": round(min(times), 3),
        "p50_ms": round(statistics.median(times), 3),
        "p95_ms": round(percentile(times, 95), 3),
        "max_ms": round(max(times), 3),
        "mean_ms": round(statistics.mean(times), 3),
    }


def explain_error(exc, database, table):
    """Turn Doris's errCode = 2 into the repair commands that fix it."""
    message = str(exc)
    tablet = TABLET_RE.search(message)
    backend = BACKEND_RE.search(message)

    print(f"  !! {exc}")
    if "no queryable replica" not in message:
        return

    print(f"\n  {database}.{table}: a tablet has no queryable replica. "
          "Most likely its only replica is flagged isBad=true.")
    print("  Check which tablets are bad:")
    print(f"    docker exec doris mysql -h127.0.0.1 -P9030 -uroot -e \\")
    print(f"      \"ADMIN SHOW REPLICA STATUS FROM {database}.{table} WHERE IsBad = true;\"")
    if tablet:
        tid = tablet.group(1)
        print(f"\n  Offending tablet {tid}. Repair in this order:")
        print(f"    1) ADMIN REPAIR TABLE {database}.{table};")
        if backend:
            print(f"    2) ADMIN SET REPLICA STATUS PROPERTIES(\"tablet_id\" = \"{tid}\", "
                  f"\"backend_id\" = \"{backend.group(1)}\", \"status\" = \"normal\");")
        print(f"    3) last resort: rebuild the table from doris/ddl.sql and reload.")
    print()


CGROUP_FILES = ("/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.stat")


def container_usage(container):
    
    empty = {"cpu_s": None, "mem_mib": None}
    if not container:
        return empty
    try:
        done = subprocess.run(
            ["docker", "exec", container, "cat", *CGROUP_FILES],
            capture_output=True, text=True, timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return empty
    if done.returncode != 0:
        return empty

    cpu_s = mem_mib = None
    for line in done.stdout.splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        if parts[0] == "usage_usec":
            cpu_s = int(parts[1]) / 1e6          # cumulative CPU seconds
        elif parts[0] == "anon":
            mem_mib = int(parts[1]) / 2 ** 20    # anonymous RSS, cache excluded
    return {"cpu_s": cpu_s, "mem_mib": mem_mib}


def cost(before, after, queries):
    """Per-query CPU cost + container footprint for one workload."""
    cpu_ms = None
    if (before["cpu_s"] is not None and after["cpu_s"] is not None and queries):
        cpu_ms = round((after["cpu_s"] - before["cpu_s"]) * 1000 / queries, 3)
    mem = after["mem_mib"]
    return {
        "cpu_ms_per_query": cpu_ms,
        "container_mem_mib": None if mem is None else round(mem, 1),
    }


def preflight(cursor, database, tables):
    bad, checked = [], []
    for table in tables:
        try:
            cursor.execute(f"ADMIN SHOW REPLICA STATUS FROM {database}.{table}")
            columns = [d[0].lower() for d in cursor.description]
            for row in cursor.fetchall():
                record = dict(zip(columns, row))
                if str(record.get("isbad", "")).lower() in ("true", "1"):
                    bad.append((table, record.get("tabletid"), record.get("backendid")))
            checked.append(table)
        except pymysql.err.MySQLError as exc:
            print(f"preflight: cannot inspect {database}.{table} -- {exc}")
            print("          (does the table exist? did doris/ddl.sql + the load run?)")
    return bad, checked


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9030)
    parser.add_argument("--user", default="root")
    parser.add_argument("--password", default="")
    parser.add_argument("--database", default="retail")
    parser.add_argument("--runs", type=int, default=500)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--outdir", default="bench")
    parser.add_argument("--no-preflight", action="store_true",
                        help="skip the isBad replica check")
    parser.add_argument("--container", default="doris",
                        help="docker container to read cgroup CPU/memory from "
                             "(empty string disables the resource columns)")
    args = parser.parse_args()

    if args.runs < 1:
        parser.error("--runs must be >= 1")
    if args.warmup < 0:
        parser.error("--warmup must be >= 0")

    os.makedirs(args.outdir, exist_ok=True)

    def connect(attempts=3):
        last = None
        for attempt in range(attempts):
            try:
                return pymysql.connect(
                    host=args.host, port=args.port, user=args.user,
                    password=args.password, database=args.database,
                    autocommit=True, connect_timeout=10,
                )
            except pymysql.err.MySQLError as exc:
                last = exc
                if attempt + 1 < attempts:
                    print(f"connect failed ({exc}); retrying in 2s ...")
                    time.sleep(2)
        raise SystemExit(f"cannot connect to {args.host}:{args.port}"
                         f"/{args.database}: {last}")

    sqls = list(WORKLOADS.values())
    tables = sorted({m.group(1) for sql in sqls for m in FROM_RE.finditer(sql)})
    conns = [connect() for _ in sqls]
    cursors = [c.cursor() for c in conns]

    summary_rows, raw_rows = [], []
    failed = []

    if not args.no_preflight:
        bad, checked = preflight(cursors[0], args.database, tables)
        if bad:
            print("preflight: replicas flagged isBad=true ->")
            for table, tablet, backend in bad:
                print(f"  {args.database}.{table}  tablet={tablet} backend={backend}")
            print("  fix: ADMIN REPAIR TABLE <db>.<table>;  "
                  "then re-check with ADMIN SHOW REPLICA STATUS.\n")
        elif checked:
            print(f"preflight: no bad replicas in "
                  f"{', '.join(f'{args.database}.{t}' for t in checked)}\n")

    def record(workload, times, rows, error, res):
        if times:
            s = summarize(times)
            s.update({"workload": workload, "rows": rows})
            s.update(res)
            summary_rows.append(s)
            raw_rows.extend(
                {"workload": workload, "run": i, "ms": round(ms, 3), "rows": rows}
                for i, ms in enumerate(times)
            )
            note = f"  (partial: {error})" if error else ""
            cpu = "-" if res["cpu_ms_per_query"] is None else f"{res['cpu_ms_per_query']:.2f}"
            mem = "-" if res["container_mem_mib"] is None else f"{res['container_mem_mib']:.0f}"
            print(f"{workload:20s} {rows:5d} {s['p50_ms']:7.1f}ms "
                  f"{s['p95_ms']:7.1f}ms {s['max_ms']:7.1f}ms "
                  f"{cpu:>7s} {mem:>8s}{note}")
        else:
            failed.append(workload)
            print(f"{workload:20s}  FAILED  {error}")

    try:
        print(f"{'workload':20s} {'rows':>5s} {'p50':>8s} {'p95':>8s} {'max':>8s} "
              f"{'cpu/q':>7s} {'mem':>8s}")

        for i, (name, sql) in enumerate(WORKLOADS.items()):
            before = container_usage(args.container)
            times, rows, error = bench(cursors[i], sql, args.runs, args.warmup)
            after = container_usage(args.container)
            if error:
                table = FROM_RE.search(sql).group(1)
                print(f"\n[{name}] failed against {args.database}.{table}:")
                explain_error(error, args.database, table)
            record(name, times, rows, error, cost(before, after, len(times)))

        before = container_usage(args.container)
        times, rows, error = bench_parallel(cursors, sqls, args.runs, args.warmup)
        after = container_usage(args.container)
        record("dashboard_parallel", times, rows, error,
               cost(before, after, len(sqls) * len(times)))
    finally:
        for c in cursors:
            c.close()
        for c in conns:
            c.close()

    summary_path = os.path.join(args.outdir, "latency_summary_doris.csv")
    raw_path = os.path.join(args.outdir, "latency_raw_doris.csv")
    with open(summary_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=[
            "workload", "rows", "runs",
            "min_ms", "p50_ms", "p95_ms", "max_ms", "mean_ms",
            "cpu_ms_per_query", "container_mem_mib",
        ])
        writer.writeheader()
        writer.writerows(summary_rows)
    with open(raw_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["workload", "run", "ms", "rows"])
        writer.writeheader()
        writer.writerows(raw_rows)

    print(f"\nsummary -> {summary_path}")
    print(f"raw     -> {raw_path}")

    if failed:
        print(f"\n{len(failed)} workload(s) produced no samples: {', '.join(failed)}")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
