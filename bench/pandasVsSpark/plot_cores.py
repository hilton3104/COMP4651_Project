import csv
import os
import statistics
import tempfile

os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "mplconfig"))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import psutil

HERE = os.path.dirname(os.path.abspath(__file__))


def load(path):
    rows = list(csv.DictReader(open(path)))
    for r in rows:
        for k in ("factor", "n_cores", "rows_in", "rows_out"):
            r[k] = int(r[k]) if r[k] else None
        for k in ("external_s", "startup_s", "data_s", "peak_mem_mb"):
            r[k] = float(r[k]) if r[k] else None
    return rows


def med(rows, factor, n, key="data_s"):
    vals = [r[key] for r in rows if r["factor"] == factor and r["n_cores"] == n and r[key]]
    return statistics.median(vals) if vals else None


def pandas_baseline():
    path = os.environ.get("THREE_WAY_SUMMARY", os.path.join(HERE, "three_way_summary.csv"))
    if not os.path.exists(path):
        return None
    for r in csv.DictReader(open(path)):
        if r["config"] == "pandas-1core" and r["metric"] == "data_s":
            return float(r["median"])
    return None


def main():
    rows = load(os.environ.get("IN_CSV", os.path.join(HERE, "cores_raw.csv")))
    factors = sorted({r["factor"] for r in rows})
    ns = sorted({r["n_cores"] for r in rows})
    base = {f: med(rows, f, 1) for f in factors}
    pbase = pandas_baseline()
    note = os.environ.get("BENCH_NOTE", "")
    footer = note or f"{psutil.cpu_count(logical=True)} logical cores, {psutil.virtual_memory().total / 2**30:.0f} GB RAM"

    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.6))

    ax = axes[0]
    for f, color in zip(factors, ["#2e86c1", "#c0392b", "#7f8c8d"]):
        xs = [n for n in ns if med(rows, f, n)]
        ys = [med(rows, f, n) for n in xs]
        ax.plot(xs, ys, marker="o", color=color, label=f"{f}x data")
        for x, y in zip(xs, ys):
            ax.annotate(f"{y:.2f}s", (x, y), textcoords="offset points",
                        xytext=(0, 8), fontsize=7, ha="center", color=color)
    if pbase:
        ax.axhline(pbase, color="#2e86c1", linestyle="--", linewidth=1)
        ax.annotate(f"pandas 1 core: {pbase:.2f}s", (ns[0], pbase),
                    textcoords="offset points", xytext=(2, 4), fontsize=7, color="#2e86c1")
    ax.set_xticks(ns)
    ax.set_xlabel("Spark cores (local[n])")
    ax.set_ylabel("compute time (s)")
    ax.margins(y=0.15)
    ax.set_title("Time vs allocated cores")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)

    ax = axes[1]
    for f, color, dy in zip(factors, ["#2e86c1", "#c0392b", "#7f8c8d"], (-14, 9, 9)):
        if not base.get(f):
            continue
        xs = [n for n in ns if med(rows, f, n)]
        ys = [base[f] / med(rows, f, n) for n in xs]
        ax.plot(xs, ys, marker="o", color=color, label=f"{f}x data")
        pass
    ax.plot(ns, ns, linestyle=":", color="gray", label="ideal (linear)")

    quick, eff = [], []
    for f in factors:
        if not base.get(f):
            continue
        for n in ns:
            t = med(rows, f, n)
            if t:
                quick.append(base[f] / t)
                if n > 1:
                    eff.append(base[f] / t / n * 100)
    if quick:
        label = (f"measured speedup {min(quick):.2f}-{max(quick):.2f}x")
        if eff:
            label += f"\nefficiency at n>1: <= {max(eff):.0f}%"
        ax.text(0.40, 0.45, label, transform=ax.transAxes, fontsize=8, color="#555",
                bbox=dict(boxstyle="round", facecolor="white", edgecolor="#ccc"))
    ax.set_xticks(ns)
    ax.set_xlabel("Spark cores (local[n])")
    ax.set_ylabel("speedup vs local[1]")
    ax.set_title("Speedup and parallel efficiency")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)

    fig.suptitle(f"Same monthly aggregation, cores sweep | {footer}", fontsize=9)
    fig.tight_layout()
    out = os.environ.get("OUT_PNG", os.path.join(HERE, "fig_cores.png"))
    fig.savefig(out, dpi=200)
    print("saved", out)


if __name__ == "__main__":
    main()
