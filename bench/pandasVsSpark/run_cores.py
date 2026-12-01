import csv
import json
import os
import statistics
import subprocess
import sys
import time

import psutil

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
RUNS = int(os.environ.get("RUNS", "3"))
WARMUP = int(os.environ.get("WARMUP", "1"))
CORES = os.environ.get("CORES", "1,2,4,8,all").split(",")
FACTORS = [int(x) for x in os.environ.get("FACTORS", "1,10").split(",")]
SCRIPT = os.path.join(HERE, "spark_agg_probe.py")
OUT_DIR = os.environ.get("OUT_DIR", HERE)
os.makedirs(OUT_DIR, exist_ok=True)
EVENTLOG_DIR = os.environ.get("EVENTLOG_DIR", "")

RAW_FIELDS = ["factor", "master", "n_cores", "run", "external_s", "startup_s",
              "data_s", "peak_mem_mb", "rows_in", "rows_out", "revenue"]
SUMMARY_FIELDS = ["factor", "master", "n_cores", "metric", "median", "min", "max", "n"]


def resolve(cores):
    cpu = psutil.cpu_count(logical=True)
    if cores == "all":
        return "local[*]", cpu
    n = int(cores)
    if n > cpu:
        return None, n
    return f"local[{n}]", n


def run_once(master, factor):
    env = {**os.environ, "SPARK_MASTER": master, "FACTOR": str(factor)}
    if EVENTLOG_DIR:
        os.makedirs(EVENTLOG_DIR, exist_ok=True)
        env["SPARK_EVENTLOG_DIR"] = os.path.join(EVENTLOG_DIR, f"f{factor}_{master.replace('[', '').replace(']', '').replace('*', 'all')}")
    started = time.perf_counter()
    proc = subprocess.run([sys.executable, SCRIPT], capture_output=True, text=True,
                          env=env, cwd=ROOT)
    wall = time.perf_counter() - started
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"child failed: {master} factor={factor}")
    payload = json.loads([l for l in proc.stdout.splitlines() if l.startswith("{")][-1])
    payload["external_s"] = round(wall, 3)
    return payload


def main():
    plan = []
    for cores in CORES:
        master, n = resolve(cores)
        if master is None:
            print(f"skip local[{n}]: machine has only {psutil.cpu_count(logical=True)} logical cores")
            continue
        plan.append((master, n))
    print("masters:", [m for m, _ in plan])

    for factor in FACTORS:
        for master, _ in plan:
            for _ in range(WARMUP):
                run_once(master, factor)

    rows = []
    for factor in FACTORS:
        for i in range(RUNS):
            for master, n in plan:
                payload = run_once(master, factor)
                payload.update({"factor": factor, "master": master, "n_cores": n, "run": i + 1})
                rows.append(payload)
                print(f"f={factor:<3} run{i + 1} {master:12} "
                      f"data={payload['data_s']:6.3f}s mem={payload.get('peak_mem_mb')}MB")

    raw = os.path.join(OUT_DIR, "cores_raw.csv")
    with open(raw, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=RAW_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    summary = os.path.join(OUT_DIR, "cores_summary.csv")
    with open(summary, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=SUMMARY_FIELDS)
        writer.writeheader()
        for factor in FACTORS:
            for master, n in plan:
                sub = [r for r in rows if r["factor"] == factor and r["master"] == master]
                for metric in ("external_s", "data_s", "peak_mem_mb"):
                    vals = [r[metric] for r in sub if r.get(metric) is not None]
                    if not vals:
                        continue
                    writer.writerow({
                        "factor": factor, "master": master, "n_cores": n,
                        "metric": metric,
                        "median": round(statistics.median(vals), 3),
                        "min": round(min(vals), 3),
                        "max": round(max(vals), 3),
                        "n": len(vals),
                    })

    print()
    for factor in FACTORS:
        base = [r for r in rows if r["factor"] == factor and r["n_cores"] == 1]
        if not base:
            continue
        t1 = statistics.median([r["data_s"] for r in base])
        print(f"== factor {factor} (T1={t1:.3f}s) ==")
        for master, n in plan:
            sub = [r for r in rows if r["factor"] == factor and r["master"] == master]
            t = statistics.median([r["data_s"] for r in sub])
            print(f"  {master:12} n={n:2} data={t:6.3f}s speedup={t1 / t:4.2f}x efficiency={t1 / t / n * 100:5.1f}%")

    print(f"\nraw:     {raw}")
    print(f"summary: {summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
