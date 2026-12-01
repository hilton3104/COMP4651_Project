# Pipeline cost by stage: Spark session start-up, work, and residual overhead.

import csv
import os
import statistics
import tempfile

os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "mplconfig"))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.environ.get("RESULTS_DIR", os.path.join(os.path.dirname(HERE), "results"))
OUT = os.environ.get("OUT_PNG", os.path.join(os.path.dirname(HERE), "figures", "fig_pipeline.png"))
NOTE = os.environ.get("BENCH_NOTE", "")

STAGES = [("clean", "spark_clean.py"), ("agg", "spark_agg.py")]
PARTS = [("startup_s", "session start-up", "#7f8c8d"),
         ("data_s", "work", "#2e86c1"),
         ("overhead_s", "other overhead", "#d5dbdb")]


def load(prefix):
    path = os.path.join(RESULTS, f"{prefix}_times_raw.csv")
    rows = list(csv.DictReader(open(path)))
    return {k: statistics.median(float(r[k]) for r in rows) for k, _, _ in PARTS}


def main():
    data = [(label, load(prefix)) for prefix, label in STAGES]
    fig, ax = plt.subplots(figsize=(7.6, 4.2))
    bottom = [0.0] * len(data)
    for key, label, color in PARTS:
        vals = [d[key] for _, d in data]
        bars = ax.bar([n for n, _ in data], vals, bottom=bottom, label=label, color=color)
        for b, v, bt in zip(bars, vals, bottom):
            if v > 1.0:
                ax.text(b.get_x() + b.get_width() / 2, bt + v / 2, f"{v:.1f}s",
                        ha="center", va="center", fontsize=8)
        bottom = [b + v for b, v in zip(bottom, vals)]

    for i, (_, d) in enumerate(data):
        ax.text(i, bottom[i] + 0.6, f"{bottom[i]:.1f}s", ha="center", fontsize=8, fontweight="bold")

    ax.set_ylim(0, max(bottom) * 1.15)
    ax.set_ylabel("seconds")
    ax.set_title("Spark pipeline cost by stage (median)", fontsize=10)
    ax.grid(axis="y", alpha=0.3)
    ax.legend(fontsize=8, loc="upper left")
    if NOTE:
        fig.suptitle(NOTE, fontsize=8)
    fig.tight_layout()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    fig.savefig(OUT, dpi=200)
    print("saved", OUT)


if __name__ == "__main__":
    main()
