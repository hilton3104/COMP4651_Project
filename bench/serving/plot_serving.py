#!/usr/bin/env python3
"""Figures for E4 (Doris vs DuckDB) and E5 (pre-aggregated vs detail).

Reads the summary CSVs produced by the benchmark scripts:

    RESULTS_DIR=bench/results OUT_DIR=figures python bench/serving/plot_serving.py
"""

import csv
import os
import tempfile

os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "mplconfig"))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
RESULTS_DIR = os.environ.get("RESULTS_DIR", os.path.join(ROOT, "bench", "results"))
OUT_DIR = os.environ.get("OUT_DIR", RESULTS_DIR)
NOTE = os.environ.get("BENCH_NOTE", "")

LABELS = {
    "monthly_revenue": "monthly\nrevenue",
    "hour_weekday": "hour x\nweekday",
    "product_top20": "product\ntop-20",
    "dashboard_parallel": "dashboard\n(3 in parallel)",
}


def read(name):
    path = os.path.join(RESULTS_DIR, name)
    return list(csv.DictReader(open(path)))


def bar_panel(ax, workloads, series, title, ylabel="latency (ms)"):
    width = 0.36
    xs = list(range(len(workloads)))
    for j, (label, color, lookup) in enumerate(series):
        vals = [lookup(w) for w in workloads]
        pos = [i + (j - 0.5) * width for i in xs]
        bars = ax.bar(pos, vals, width, label=label, color=color)
        for b, v in zip(bars, vals):
            ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.1f}",
                    ha="center", va="bottom", fontsize=7)
    ax.set_xticks(xs)
    ax.set_xticklabels([LABELS.get(w, w) for w in workloads], fontsize=8)
    ax.set_ylabel(ylabel)
    ax.set_title(title, fontsize=10)
    ax.grid(axis="y", alpha=0.3)
    ax.legend(fontsize=8)


def fig_e4():
    doris = {r["workload"]: r for r in read("latency_summary_doris.csv")}
    duck = {r["workload"]: r for r in read("latency_summary_duckdb.csv")}
    workloads = [w for w in LABELS if w in doris and w in duck]

    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.2))
    bar_panel(
        axes[0], workloads,
        [("Doris (p50)", "#c0392b", lambda w: float(doris[w]["p50_ms"])),
         ("DuckDB (p50)", "#2e86c1", lambda w: float(duck[w]["p50_ms"]))],
        "Median query latency",
    )
    bar_panel(
        axes[1], workloads,
        [("Doris (p95)", "#e6b0aa", lambda w: float(doris[w]["p95_ms"])),
         ("DuckDB (p95)", "#aed6f1", lambda w: float(duck[w]["p95_ms"]))],
        "p95 query latency",
    )
    dm = max(float(r["container_mem_mib"]) for r in doris.values()) / 1024
    um = max(float(r["proc_mem_mib"]) for r in duck.values())
    note = f"{NOTE} | " if NOTE else ""
    fig.suptitle(
        f"Serving layer: Doris vs DuckDB (DuckDB materialised, threads=2)\n"
        f"{note}Doris container {dm:.1f} GiB vs DuckDB process {um:.0f} MiB",
        fontsize=8,
    )
    fig.tight_layout()
    out = os.path.join(OUT_DIR, "fig_e4_latency.png")
    fig.savefig(out, dpi=200)
    print("saved", out)


def fig_e5():
    rows = read("e5_summary.csv")
    by = {(r["workload"], r["path"]): r for r in rows}
    workloads = [w for w in LABELS if (w, "A_agg_tables") in by]

    fig, ax = plt.subplots(figsize=(7.2, 4.2))
    bar_panel(
        ax, workloads,
        [("A: query agg tables", "#7f8c8d",
          lambda w: float(by[(w, "A_agg_tables")]["p50_ms"])),
         ("B: aggregate detail", "#f39c12",
          lambda w: float(by[(w, "B_detail")]["p50_ms"]))],
        "Pre-aggregated tables vs aggregating the 525k-row detail table",
    )
    note = f"{NOTE} | " if NOTE else ""
    fig.suptitle(f"E5: pre-aggregated tables vs detail aggregation\n{note}p50 of 200 runs",
                 fontsize=8)
    fig.tight_layout()
    out = os.path.join(OUT_DIR, "fig_e5_preagg.png")
    fig.savefig(out, dpi=200)
    print("saved", out)


if __name__ == "__main__":
    os.makedirs(OUT_DIR, exist_ok=True)
    fig_e4()
    fig_e5()
