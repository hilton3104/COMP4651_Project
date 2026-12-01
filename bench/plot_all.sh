#!/usr/bin/env bash
# Regenerate every figure from bench/results into bench/figures.
#
#   BENCH_NOTE="EC2 t3.large, 2 vCPU, 8 GB, Ubuntu 26.04, JDK 17" bash bench/plot_all.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source venv/bin/activate

export MPLCONFIGDIR="${MPLCONFIGDIR:-/tmp/mplconfig}"
R="bench/results"
F="bench/figures"
mkdir -p "$F"

IN_CSV="$R/three_way.csv" OUT_PNG="$F/fig_three_way.png" \
  python bench/pandasVsSpark/plot_three_way.py

IN_CSV="$R/scaling_raw.csv" OUT_PNG="$F/fig_scaling.png" \
  python bench/pandasVsSpark/plot_scaling.py

IN_CSV="$R/cores_raw.csv" THREE_WAY_SUMMARY="$R/three_way_summary.csv" \
  OUT_PNG="$F/fig_cores.png" python bench/pandasVsSpark/plot_cores.py

IN_CSV="$R/clean_times_raw.csv" OUT_PNG="$F/fig_pipeline.png" \
  python bench/pandasVsSpark/plot_pipeline.py

RESULTS_DIR="$R" OUT_DIR="$F" python bench/serving/plot_serving.py

echo
ls -1 "$F"
