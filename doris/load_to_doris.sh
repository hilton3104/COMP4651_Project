# Load every Parquet table into Doris with Stream Load.
#   1. create the tables once:
#        docker exec -i doris mysql -uroot -P9030 -h127.0.0.1 < doris/ddl.sql
#   2. load (and reload) the data any time:
#        bash doris/load_to_doris.sh

set -euo pipefail

DORIS_HOST="${DORIS_HOST:-127.0.0.1}"
DORIS_HTTP_PORT="${DORIS_HTTP_PORT:-8030}"
DORIS_MYSQL_PORT="${DORIS_MYSQL_PORT:-9030}"
DORIS_DB="${DORIS_DB:-retail}"
DORIS_USER="${DORIS_USER:-root}"
DORIS_PASSWORD="${DORIS_PASSWORD:-}"
DORIS_CONTAINER="${DORIS_CONTAINER:-doris}"
DATA_DIR="${DATA_DIR:-data}"

# table | local parquet dir | expected rows | measure column | expected sum
TABLES=(
  "sales|${DATA_DIR}/sales|524873|revenue|10631048.74"
  "returns|${DATA_DIR}/returns|10587|return_value|893979.73"
  "agg_month_country|${DATA_DIR}/agg_month_country|302|revenue|10631048.74"
  "agg_daily_hour_country|${DATA_DIR}/agg_daily_hour_country|4940|revenue|10631048.74"
  "agg_month_country_product|${DATA_DIR}/agg_month_country_product|65929|revenue|10246820.87"
)

command -v curl >/dev/null 2>&1 || { echo "error: curl not found" >&2; exit 1; }

MYSQL_ARGS=(-u "${DORIS_USER}")
if [[ -n "${DORIS_PASSWORD}" ]]; then
  MYSQL_ARGS+=("-p${DORIS_PASSWORD}")
fi

# Prefer a local mysql client; fall back to the client inside the container.
if command -v mysql >/dev/null 2>&1; then
  mysql_exec() {
    mysql -h "${DORIS_HOST}" -P "${DORIS_MYSQL_PORT}" "${MYSQL_ARGS[@]}" -N -B -e "$1"
  }
elif command -v docker >/dev/null 2>&1 &&
     docker ps --format '{{.Names}}' | grep -qx "${DORIS_CONTAINER}"; then
  mysql_exec() {
    docker exec "${DORIS_CONTAINER}" mysql \
      -h 127.0.0.1 -P "${DORIS_MYSQL_PORT}" "${MYSQL_ARGS[@]}" -N -B -e "$1"
  }
else
  echo "error: no mysql client on PATH and container '${DORIS_CONTAINER}' is not running" >&2
  exit 1
fi

shopt -s nullglob
failures=0

for spec in "${TABLES[@]}"; do
  IFS='|' read -r table dir expected_rows measure expected_sum <<< "${spec}"

  echo
  echo "==> ${table}"
  mysql_exec "TRUNCATE TABLE \`${DORIS_DB}\`.\`${table}\`;"

  files=("${dir}"/*.parquet)
  if (( ${#files[@]} == 0 )); then
    echo "error: no parquet files under ${dir}" >&2
    exit 1
  fi

  total=0
  for file in "${files[@]}"; do
    # --location-trusted is required: the FE answers 307 and redirects the
    # upload to a BE, and curl only follows it (with credentials) with this flag.
    response="$(curl -sS --location-trusted \
      -u "${DORIS_USER}:${DORIS_PASSWORD}" \
      -H "format: parquet" \
      -H "Expect: 100-continue" \
      -H "timeout: 600" \
      -T "${file}" \
      "http://${DORIS_HOST}:${DORIS_HTTP_PORT}/api/${DORIS_DB}/${table}/_stream_load")"

    status="$(printf '%s' "${response}" | sed -n 's/.*"Status"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')"
    rows="$(printf '%s' "${response}" | sed -n 's/.*"NumberLoadedRows"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\).*/\1/p')"
    rows="${rows:-0}"

    if [[ "${status}" != "Success" ]]; then
      echo "error: ${table} <- $(basename "${file}")" >&2
      printf '%s\n' "${response}" >&2
      exit 1
    fi

    total=$((total + rows))
    printf '    %-66s %8s rows\n' "$(basename "${file}")" "${rows}"
  done

  actual_rows="$(mysql_exec "SELECT COUNT(*) FROM \`${DORIS_DB}\`.\`${table}\`;")"
  actual_sum="$(mysql_exec "SELECT ROUND(SUM(\`${measure}\`), 2) FROM \`${DORIS_DB}\`.\`${table}\`;")"

  echo "    files=${#files[@]} loaded=${total} table_rows=${actual_rows} ${measure}=${actual_sum}"

  if [[ "${actual_rows}" != "${expected_rows}" ]]; then
    echo "    MISMATCH: expected ${expected_rows} rows, got ${actual_rows}" >&2
    failures=$((failures + 1))
  fi
  if ! awk -v a="${actual_sum}" -v b="${expected_sum}" \
       'BEGIN { d = a - b; if (d < 0) d = -d; exit (d < 0.01) ? 0 : 1 }'; then
    echo "    MISMATCH: expected ${measure} ${expected_sum}, got ${actual_sum}" >&2
    failures=$((failures + 1))
  fi
done

echo
if (( failures > 0 )); then
  echo "done with ${failures} mismatch(es)" >&2
  exit 1
fi
echo "all tables loaded and verified"
