#!/usr/bin/env bash
# Print a manifest of bench/results so the submission bundle can be checked.
set -euo pipefail
cd "$(dirname "$0")/.."
R="bench/results"
mkdir -p "$R"

expected=(
  clean_times_raw.csv agg_times_raw.csv
  three_way.csv scaling_raw.csv cores_raw.csv
  latency_raw_doris.csv latency_raw_duckdb.csv
  e5_raw.csv
)

echo "== bench/results =="
for f in "${expected[@]}"; do
  if [ -f "$R/$f" ]; then
    printf '  present  %-28s %6s rows\n' "$f" "$(($(wc -l < "$R/$f") - 1))"
  else
    printf '  MISSING  %s\n' "$f"
  fi
done

echo
echo "== figures =="
ls -1 bench/figures 2>/dev/null || echo "  (none yet: run bench/plot_all.sh)"
