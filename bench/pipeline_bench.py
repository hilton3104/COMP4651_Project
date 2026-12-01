""" Run one Spark pipeline stage N times and write raw + summary CSVs.

    Used by run_clean_bench.py and run_agg_bench.py.
"""

import csv
import json
import os
import statistics
import subprocess
import sys
import time


def run_child(child: str) -> dict:
    started = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, child], capture_output=True, text=True
    )
    external = time.perf_counter() - started
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout or "")
        sys.stderr.write(proc.stderr or "")
        raise SystemExit(f"child failed: {child}")
    lines = [line for line in proc.stdout.splitlines() if line.startswith("{")]
    payload = json.loads(lines[-1])
    payload["external_s"] = round(external, 3)
    return payload


def main(child: str, prefix: str) -> int:
    runs = int(os.environ.get("RUNS", "5"))
    warmup = int(os.environ.get("WARMUP", "1"))
    out_dir = os.environ.get("OUT_DIR", "bench/results")
    os.makedirs(out_dir, exist_ok=True)

    for _ in range(warmup):
        run_child(child)

    rows = [run_child(child) for _ in range(runs)]
    for row in rows:
        row["overhead_s"] = round(
            row["external_s"] - row["startup_s"] - row["data_s"], 3
        )

    raw_path = os.path.join(out_dir, f"{prefix}_times_raw.csv")
    with open(raw_path, "w", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=["run", "external_s", "startup_s", "data_s", "overhead_s"]
        )
        writer.writeheader()
        for i, row in enumerate(rows, 1):
            writer.writerow({"run": i, **row})

    summary_path = os.path.join(out_dir, f"{prefix}_times_summary.csv")
    with open(summary_path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["metric", "median_s", "min_s", "max_s"])
        for key in ("external_s", "startup_s", "data_s", "overhead_s"):
            values = [row[key] for row in rows]
            writer.writerow([
                key,
                round(statistics.median(values), 3),
                round(min(values), 3),
                round(max(values), 3),
            ])

    print(f"{prefix}: " + ", ".join(
        f"{k}={statistics.median([r[k] for r in rows]):.3f}"
        for k in ("external_s", "startup_s", "data_s", "overhead_s")
    ))
    print(f"raw:     {raw_path}")
    print(f"summary: {summary_path}")
    return 0
