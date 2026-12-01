#!/usr/bin/env bash
# Run every experiment in report order and collect the CSVs.
#
#   export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
#   bash bench/run_all.sh
#
# Optional:
#   RUNS_E0=5 RUNS_E1=5 RUNS_E2=3 RUNS_E3=3 SERVING_RUNS=200 E5_RUNS=200
#   FACTORS=1,3,10 CORES=1,2 FACTORS_CORES=1,10
#   EVENTLOG=1        capture Spark event logs for E3 (evidence for task counts)
#   PLOT=1            regenerate all figures at the end
set -euo pipefail
cd "$(dirname "$0")/.."

: "${JAVA_HOME:?set JAVA_HOME to a JDK 17 (Spark 3.5.1 does not support 21+)}"
source venv/bin/activate

PYVER="$(python -c 'import sys; print("%d.%d" % sys.version_info[:2])')"
case "$PYVER" in
  3.10|3.11|3.12) ;;
  *) echo "warning: Python $PYVER is outside the supported range (3.10-3.12); see bench/readme.md" >&2 ;;
esac

export OUT_DIR="bench/results"
mkdir -p "$OUT_DIR"

RUNS_E0="${RUNS_E0:-5}"
RUNS_E1="${RUNS_E1:-5}"
RUNS_E2="${RUNS_E2:-3}"
RUNS_E3="${RUNS_E3:-3}"
SERVING_RUNS="${SERVING_RUNS:-200}"
E5_RUNS="${E5_RUNS:-200}"
FACTORS="${FACTORS:-1,3,10}"
CORES="${CORES:-1,2}"
FACTORS_CORES="${FACTORS_CORES:-1,10}"

step() { printf '\n========== %s ==========\n' "$1"; }

step "E0  Spark pipeline cost (clean, agg)"
OUT_DIR="$OUT_DIR" RUNS="$RUNS_E0" python bench/run_clean_bench.py
OUT_DIR="$OUT_DIR" RUNS="$RUNS_E0" python bench/run_agg_bench.py

step "E1  engine comparison (pandas / Spark local[1] / local[*])"
OUT_DIR="$OUT_DIR" RUNS="$RUNS_E1" python bench/pandasVsSpark/run_three_way.py

step "E2  scaling (1x / 3x / 10x)"
OUT_DIR="$OUT_DIR" RUNS="$RUNS_E2" FACTORS="$FACTORS" python bench/pandasVsSpark/run_scaling.py

step "E3  cores (local[1] vs local[2])"
if [ "${EVENTLOG:-0}" = "1" ]; then
  export EVENTLOG_DIR="bench/results/eventlogs"
  mkdir -p "$EVENTLOG_DIR"
  echo "event logs -> $EVENTLOG_DIR"
fi
OUT_DIR="$OUT_DIR" RUNS="$RUNS_E3" CORES="$CORES" FACTORS="$FACTORS_CORES" \
  python bench/pandasVsSpark/run_cores.py

step "E4  serving layer (Doris vs DuckDB)"
python bench/serving/doris_query_time.py --runs "$SERVING_RUNS" --outdir "$OUT_DIR"
python bench/serving/duckdb_query_time.py --runs "$SERVING_RUNS" --outdir "$OUT_DIR" \
  --materialize --threads 2 --memory-limit 2GB

step "E5  pre-aggregated tables vs detail aggregation"
if ! python bench/serving/e5_preagg_vs_detail.py --runs "$E5_RUNS" --outdir "$OUT_DIR"; then
  echo "warning: E5 correctness check failed; the CSVs were still written" >&2
fi

if [ "${EVENTLOG:-0}" = "1" ] && [ -d "${EVENTLOG_DIR:-}" ]; then
  step "E3 evidence: tasks per stage"
  python bench/pandasVsSpark/eventlog_summary.py "$EVENTLOG_DIR" | tee "$OUT_DIR/eventlog_summary.txt"
fi

if [ "${PLOT:-0}" = "1" ]; then
  step "figures"
  bash bench/plot_all.sh
fi

step "done"
ls -1 "$OUT_DIR"
