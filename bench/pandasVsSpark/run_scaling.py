import csv
import json
import os
import statistics
import subprocess
import sys
import time

import pyarrow.dataset as ds

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
RUNS = int(os.environ.get("RUNS", "3"))
WARMUP = int(os.environ.get("WARMUP", "1"))
FACTORS = [int(x) for x in os.environ.get("FACTORS", "1,3,10").split(",")]
OUT_DIR = os.environ.get("OUT_DIR", HERE)
os.makedirs(OUT_DIR, exist_ok=True)
SALES_PATH = os.path.join(ROOT, "data/sales")

CONFIGS = [
    ("pandas-1core", os.path.join(HERE, "pandas_agg_probe.py"), {}),
    ("spark-local1", os.path.join(HERE, "spark_agg_probe.py"), {"SPARK_MASTER": "local[1]"}),
    ("spark-localAll", os.path.join(HERE, "spark_agg_probe.py"), {"SPARK_MASTER": "local[*]"}),
]

RAW_FIELDS = [
    "factor", "rows_in", "config", "run", "engine", "cores", "external_s",
    "startup_s", "read_s", "data_s", "peak_mem_mb", "peak_exact_mb",
    "rows_out", "revenue",
]
SUMMARY_FIELDS = ["factor", "config", "metric", "median", "min", "max", "n"]
METRICS = ["external_s", "data_s", "peak_mem_mb", "peak_exact_mb"]


def run_once(script, extra_env, factor):
    env = {**os.environ, **extra_env, "FACTOR": str(factor)}
    started = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, script], capture_output=True, text=True, env=env, cwd=ROOT
    )
    wall = time.perf_counter() - started
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"child failed: {os.path.basename(script)} factor={factor}")
    payload = json.loads([l for l in proc.stdout.splitlines() if l.startswith("{")][-1])
    payload["external_s"] = round(wall, 3)
    return payload


def write_summary(rows):
    path = os.path.join(OUT_DIR, "scaling_summary.csv")
    with open(path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=SUMMARY_FIELDS)
        writer.writeheader()
        for factor in FACTORS:
            for name, _, _ in CONFIGS:
                sub = [r for r in rows if r["factor"] == factor and r["config"] == name]
                for metric in METRICS:
                    vals = [r[metric] for r in sub if r.get(metric) is not None]
                    if not vals:
                        continue
                    writer.writerow({
                        "factor": factor,
                        "config": name,
                        "metric": metric,
                        "median": round(statistics.median(vals), 3),
                        "min": round(min(vals), 3),
                        "max": round(max(vals), 3),
                        "n": len(vals),
                    })
    return path


def main():
    base_rows = ds.dataset(SALES_PATH, format="parquet").count_rows()
    print(f"base rows: {base_rows:,}")

    for factor in FACTORS:
        for _ in range(WARMUP):
            for _, script, extra_env in CONFIGS:
                run_once(script, extra_env, factor)

    rows = []
    for factor in FACTORS:
        for i in range(RUNS):
            for name, script, extra_env in CONFIGS:
                payload = run_once(script, extra_env, factor)
                payload.update({"factor": factor, "rows_in": base_rows * factor,
                                "config": name, "run": i + 1})
                rows.append(payload)
                print(
                    f"f={factor:<3} run{i + 1} {name:14} "
                    f"data={payload['data_s']:7.3f}s mem={payload.get('peak_mem_mb')}MB"
                )

    raw_path = os.path.join(OUT_DIR, "scaling_raw.csv")
    with open(raw_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=RAW_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    summary_path = write_summary(rows)

    print()
    for factor in FACTORS:
        print(f"== factor {factor} ({base_rows * factor:,} rows) ==")
        for name, _, _ in CONFIGS:
            sub = [r for r in rows if r["factor"] == factor and r["config"] == name]
            t = statistics.median([r["data_s"] for r in sub])
            m = [r["peak_mem_mb"] for r in sub if r.get("peak_mem_mb")]
            print(f"  {name:14} data_median={t:7.3f}s  mem_median={statistics.median(m) if m else '-'}MB")

    for factor in FACTORS:
        rev = {r["config"]: float(r["revenue"]) for r in rows if r["factor"] == factor}
        ref = rev[CONFIGS[0][0]]
        ok = all(abs(v - ref) <= 0.05 for v in rev.values())
        print(f"revenue check f={factor}: {'PASS' if ok else 'FAIL'} {rev}")

    print(f"\nraw:     {raw_path}")
    print(f"summary: {summary_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
