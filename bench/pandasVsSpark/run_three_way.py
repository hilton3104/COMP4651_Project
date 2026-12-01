import csv
import json
import os
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
RUNS = int(os.environ.get("RUNS", "5"))
WARMUP = int(os.environ.get("WARMUP", "1"))
FACTOR = os.environ.get("FACTOR", "1")
OUT_DIR = os.environ.get("OUT_DIR", HERE)
os.makedirs(OUT_DIR, exist_ok=True)
OUT = os.environ.get("OUT", "three_way.csv")
SUMMARY = os.environ.get("SUMMARY", OUT.replace(".csv", "_summary.csv"))

CONFIGS = [
    ("pandas-1core", os.path.join(HERE, "pandas_agg_probe.py"), {}),
    ("spark-local1", os.path.join(HERE, "spark_agg_probe.py"), {"SPARK_MASTER": "local[1]"}),
    ("spark-localAll", os.path.join(HERE, "spark_agg_probe.py"), {"SPARK_MASTER": "local[*]"}),
]

RAW_FIELDS = [
    "config", "run", "engine", "cores", "factor", "external_s", "startup_s",
    "read_s", "data_s", "peak_mem_mb", "peak_exact_mb", "rows_out", "revenue",
]
SUMMARY_FIELDS = ["config", "metric", "median", "min", "max", "n"]
METRICS = ["external_s", "startup_s", "read_s", "data_s", "peak_mem_mb", "peak_exact_mb"]


def run_once(script, extra_env):
    env = {**os.environ, **extra_env, "FACTOR": FACTOR}
    started = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, script], capture_output=True, text=True, env=env, cwd=ROOT
    )
    wall = time.perf_counter() - started
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"child failed: {os.path.basename(script)}")
    payload = json.loads([l for l in proc.stdout.splitlines() if l.startswith("{")][-1])
    payload["external_s"] = round(wall, 3)
    return payload


def write_summary(rows):
    path = os.path.join(OUT_DIR, SUMMARY)
    with open(path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=SUMMARY_FIELDS)
        writer.writeheader()
        for name, _, _ in CONFIGS:
            sub = [r for r in rows if r["config"] == name]
            for metric in METRICS:
                vals = [r[metric] for r in sub if r.get(metric) is not None]
                if not vals:
                    continue
                writer.writerow({
                    "config": name,
                    "metric": metric,
                    "median": round(statistics.median(vals), 3),
                    "min": round(min(vals), 3),
                    "max": round(max(vals), 3),
                    "n": len(vals),
                })
    return path


def main():
    for _ in range(WARMUP):
        for _, script, extra_env in CONFIGS:
            run_once(script, extra_env)

    rows = []
    for i in range(RUNS):
        for name, script, extra_env in CONFIGS:
            payload = run_once(script, extra_env)
            payload["config"] = name
            payload["run"] = i + 1
            rows.append(payload)
            print(
                f"run{i + 1} {name:14} external={payload['external_s']:6.2f}s "
                f"data={payload['data_s']:6.3f}s mem={payload.get('peak_mem_mb')}MB"
            )

    raw_path = os.path.join(OUT_DIR, OUT)
    with open(raw_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=RAW_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    summary_path = write_summary(rows)

    print()
    for name, _, _ in CONFIGS:
        sub = [r for r in rows if r["config"] == name]
        print(f"== {name} (factor={FACTOR}) ==")
        for key in ("external_s", "data_s", "peak_mem_mb"):
            vals = [r[key] for r in sub if r.get(key) is not None]
            if vals:
                print(
                    f"  {key:12} median={statistics.median(vals):8.3f} "
                    f"min={min(vals):8.3f} max={max(vals):8.3f}"
                )

    revenues = {r["config"]: float(r["revenue"]) for r in rows}
    ref = revenues[CONFIGS[0][0]]
    ok = all(abs(v - ref) <= 0.05 for v in revenues.values())
    print(f"\nrevenue check: {revenues}")
    print(f"revenue consistency: {'PASS' if ok else 'FAIL'} (ref={ref})")
    print(f"rows_out: {sorted({r['rows_out'] for r in rows})}")
    print(f"raw:     {raw_path}")
    print(f"summary: {summary_path}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
