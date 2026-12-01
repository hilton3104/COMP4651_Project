import csv
import math
import os
import statistics
import tempfile

os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "mplconfig"))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import psutil

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIGS = [
    ("pandas-1core", "pandas (1 core)", "#2e86c1", "o"),
    ("spark-local1", "Spark local[1]", "#e67e22", "s"),
    ("spark-localAll", "Spark local[*]", "#c0392b", "^"),
]


def load(path):
    rows = list(csv.DictReader(open(path)))
    for r in rows:
        for k in ("factor", "rows_in", "rows_out"):
            r[k] = int(r[k])
        for k in ("external_s", "startup_s", "read_s", "data_s",
                  "peak_mem_mb", "peak_exact_mb", "revenue"):
            r[k] = float(r[k]) if r[k] else None
    return rows


def series(rows, config, key):
    out = {}
    for r in rows:
        if r["config"] == config and r[key] is not None:
            out.setdefault(r["factor"], []).append(r[key])
    return {f: statistics.median(v) for f, v in sorted(out.items())}


def mem_key(config):
    return "peak_exact_mb" if config.startswith("pandas") else "peak_mem_mb"


def crossover(xs, ya, yb):
    best = None
    for i in range(len(xs) - 1):
        la, lb = math.log(ya[i]), math.log(yb[i])
        na, nb = math.log(ya[i + 1]), math.log(yb[i + 1])
        da, db = la - lb, na - nb
        if da == 0 or da * db > 0:
            continue
        t = da / (da - db)
        best = math.exp(math.log(xs[i]) + t * (math.log(xs[i + 1]) - math.log(xs[i])))
    return best


def main():
    rows = load(os.environ.get("IN_CSV", os.path.join(HERE, "scaling_raw.csv")))
    factors = sorted({r["factor"] for r in rows})
    note = os.environ.get("BENCH_NOTE", "")
    cores = psutil.cpu_count(logical=True)
    ram = psutil.virtual_memory().total / 2**30

    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.6))

    ax = axes[0]
    for key, label, color, marker in CONFIGS:
        s = series(rows, key, "data_s")
        xs, ys = list(s), list(s.values())
        ax.plot(xs, ys, marker=marker, color=color, label=label, linewidth=1.8)
        if key == "pandas-1core":
            for x, y in zip(xs, ys):
                ax.annotate(f"{y:.2f}s", (x, y), textcoords="offset points",
                            xytext=(0, 10), fontsize=7, ha="center", color=color)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(factors)
    ax.set_xticklabels([f"{f}x" for f in factors])
    ax.set_xlabel("dataset size")
    ax.set_ylabel("compute time (s, log)")
    ax.set_title("Compute time vs data size")
    ax.grid(True, which="both", alpha=0.25)
    ax.legend(fontsize=8)

    ax = axes[1]
    for key, label, color, marker in CONFIGS:
        s = series(rows, key, mem_key(key))
        ax.plot(list(s), list(s.values()), marker=marker, color=color,
                label=label, linewidth=1.8)
    ax.set_xscale("log")
    ax.set_xticks(factors)
    ax.set_xticklabels([f"{f}x" for f in factors])
    ax.set_xlabel("dataset size")
    ax.set_ylabel("peak memory (MiB)")
    ax.set_title("Peak memory vs data size")
    ax.grid(True, which="both", alpha=0.25)
    ax.legend(fontsize=8)

    footer = note or f"{cores} logical cores, {ram:.0f} GB RAM"
    fig.suptitle(f"Same monthly aggregation ({rows[0]['rows_in']:,} rows at 1x) | {footer}", fontsize=9)
    fig.tight_layout()
    out = os.environ.get("OUT_PNG", os.path.join(HERE, "fig_scaling.png"))
    fig.savefig(out, dpi=200)
    print("saved", out)


if __name__ == "__main__":
    main()
