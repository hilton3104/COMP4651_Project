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
CONFIGS = [("pandas-1core", "pandas\n(1 core)"),
           ("spark-local1", "Spark\nlocal[1]"),
           ("spark-localAll", "Spark\nlocal[*]")]
TIME_KEYS = [("external_s", "end-to-end", "#34495e"), ("data_s", "compute only", "#5dade2")]


def load(path):
    rows = list(csv.DictReader(open(path)))
    for r in rows:
        for k, _, _ in TIME_KEYS:
            r[k] = float(r[k]) if r[k] else None
        for k in ("peak_mem_mb", "peak_exact_mb"):
            r[k] = float(r[k]) if r[k] else None
    return rows


def stats(rows, config, key):
    vals = [r[key] for r in rows if r["config"] == config and r[key] is not None]
    med = statistics.median(vals)
    return med, med - min(vals), max(vals) - med


def machine_label(rows):
    groups = rows[0]["rows_out"] if rows else "?"
    note = os.environ.get("BENCH_NOTE", "")
    if note:
        return f"{note} | output = {groups} groups"
    cores = psutil.cpu_count(logical=True)
    ram = psutil.virtual_memory().total / 2**30
    return f"{cores} logical cores, {ram:.0f} GB RAM | output = {groups} groups"


def plot(path, out_png):
    rows = load(path)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
    width = 0.36
    x = list(range(len(CONFIGS)))

    ax = axes[0]
    for j, (key, label, color) in enumerate(TIME_KEYS):
        med = [stats(rows, c, key)[0] for c, _ in CONFIGS]
        pos = [i + (j - 0.5) * width for i in x]
        bars = ax.bar(pos, med, width, label=label, color=color)
        for b, v in zip(bars, med):
            ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.2f}",
                    ha="center", va="bottom", fontsize=8)
    ax.set_xticks(x)
    ax.set_xticklabels([lbl for _, lbl in CONFIGS])
    ax.set_ylabel("seconds")
    ax.set_title("Aggregation time (median of 5 runs)")
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.3)

    ax = axes[1]
    med, colors = [], []
    for c, _ in CONFIGS:
        key = "peak_exact_mb" if c.startswith("pandas") else "peak_mem_mb"
        med.append(stats(rows, c, key)[0])
        colors.append("#7f8c8d" if c.startswith("pandas") else "#c0392b")
    bars = ax.bar([lbl for _, lbl in CONFIGS], med, color=colors)
    for b, v in zip(bars, med):
        ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}",
                ha="center", va="bottom", fontsize=8)
    ax.set_ylabel("peak RSS (MiB)")
    ax.set_title("Memory footprint")
    ax.grid(axis="y", alpha=0.3)

    fig.suptitle(
        f"Same monthly aggregation | {machine_label(rows)}",
        fontsize=9,
    )
    fig.tight_layout()
    fig.savefig(out_png, dpi=200)
    print("saved", out_png)


if __name__ == "__main__":
    src = os.environ.get("IN_CSV", os.path.join(HERE, "three_way.csv"))
    out = os.environ.get("OUT_PNG", os.path.join(HERE, "fig_three_way.png"))
    plot(src, out)
