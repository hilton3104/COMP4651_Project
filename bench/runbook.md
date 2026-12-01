# RUNBOOK — running the benchmarks

Runs E0-E5 on one machine and writes every CSV to `bench/results/` and every figure to
`bench/figures/`. The application itself must already run (see [../RUNBOOK.md](../RUNBOOK.md)).

## 0. Before you start

| Requirement | Value |
|---|---|
| Instance | AWS EC2 `t3.large` (2 vCPU, 8 GB) or any 2+ vCPU / 8 GB machine |
| OS | Ubuntu 24.04 LTS or 26.04 LTS |
| Disk | **32 GiB** or more (Docker images plus the Parquet output) |
| JDK | OpenJDK **17** — Spark 3.5.1 does not support 21+ |
| Python | **3.10–3.12** |
| Doris | running and loaded (see the application runbook) |

A full run takes about 25 minutes on a two-vCPU instance; E0 (the two Spark jobs) is the largest
part. Everything runs on the instance; if you also want to run it on a macOS laptop, install
`openjdk@17` and Docker Desktop and the commands are the same.

## 1. Prepare the environment

```bash
cd ~/proj
python3 -m venv venv && source venv/bin/activate
pip install -U pip && pip install -r requirements.txt

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```

On Ubuntu 26.04 (Python 3.14) create a 3.12 environment first:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source "$HOME/.local/bin/env"
rm -rf venv && uv venv --python 3.12 venv && source venv/bin/activate
uv pip install -r requirements.txt
```

## 2. Data and warehouse

E0 regenerates `data/`, so the Parquet inputs only need to exist before E4/E5 run. The simplest order
is: load the warehouse once with the existing data, then run the suite.

If Docker is not installed yet, follow section 2.1 of the application runbook.

```bash
docker compose up -d
for i in $(seq 1 40); do
  docker exec doris mysql -h127.0.0.1 -P9030 -uroot -e "select 1" >/dev/null 2>&1 \
    && echo "doris ready" && break
  sleep 3
done
bash doris/load_to_doris.sh          # must end with "all tables loaded and verified"
```

If `data/` does not exist yet, run `python spark_clean.py && python spark_agg.py` first.

## 3. Run everything

```bash
export BENCH_NOTE="EC2 t3.large, 2 vCPU, 8 GB, Ubuntu 26.04, JDK 17"
EVENTLOG=1 PLOT=1 bash bench/run_all.sh
```

`BENCH_NOTE` is printed in the figure titles; set it to whatever machine you use.

Options (environment variables):

| Variable | Default | Meaning |
|---|---|---|
| `RUNS_E0` | 5 | measured runs for the two Spark jobs |
| `RUNS_E1` | 5 | measured runs per configuration in E1 |
| `RUNS_E2` | 3 | measured runs per point in E2 |
| `RUNS_E3` | 3 | measured runs per point in E3 |
| `SERVING_RUNS` | 200 | queries per workload in E4 |
| `E5_RUNS` | 200 | queries per workload in E5 |
| `FACTORS` | `1,3,10` | data sizes for E2 |
| `CORES` | `1,2` | core counts for E3 |
| `EVENTLOG` | 0 | set to 1 to keep Spark event logs and summarise tasks per stage |
| `PLOT` | 0 | set to 1 to regenerate all figures at the end |

A shorter run (about 10 minutes) for a smoke test:

```bash
RUNS_E0=1 RUNS_E1=1 RUNS_E2=1 RUNS_E3=1 SERVING_RUNS=20 E5_RUNS=20 \
  bash bench/run_all.sh
```

## 4. Run one experiment

```bash
export OUT_DIR=bench/results

python bench/run_clean_bench.py                                   # E0 clean
python bench/run_agg_bench.py                                     # E0 aggregate
python bench/pandasVsSpark/run_three_way.py                       # E1
FACTORS=1,3,10 RUNS=3 python bench/pandasVsSpark/run_scaling.py    # E2
CORES=1,2 FACTORS=1,10 RUNS=3 python bench/pandasVsSpark/run_cores.py   # E3
python bench/serving/doris_query_time.py --runs 200 --outdir bench/results
python bench/serving/duckdb_query_time.py --runs 200 --outdir bench/results
python bench/serving/e5_preagg_vs_detail.py --runs 200 --outdir bench/results
```

E3 with event logs (needed for the task-count evidence):

```bash
EVENTLOG_DIR=bench/results/eventlogs RUNS=3 CORES=1,2 FACTORS=1,10 \
  python bench/pandasVsSpark/run_cores.py
python bench/pandasVsSpark/eventlog_summary.py bench/results/eventlogs \
  | tee bench/results/eventlog_summary.txt
```

## 5. Figures

```bash
BENCH_NOTE="EC2 t3.large, 2 vCPU, 8 GB, Ubuntu 26.04, JDK 17" bash bench/plot_all.sh
```

Output in `bench/figures/`: `fig_pipeline.png`, `fig_three_way.png`, `fig_scaling.png`,
`fig_cores.png`, `fig_e4_latency.png`, `fig_e5_preagg.png`.

## 6. Collect the results

```bash
bash bench/collect_results.sh        # prints a manifest, flags missing CSVs
tar czf ~/bench-results.tgz bench/results bench/figures
```

## 7. Correctness checks

Every E1/E2 run prints `revenue consistency: PASS` and the row count of the output; E5 prints a
`correctness (A vs B)` block. A failing check means the two paths disagree, not that the machine is
slow — investigate before reporting the latency.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `getSubject is not supported` | JVM is 21+ | export `JAVA_HOME` pointing at JDK 17 |
| `ModuleNotFoundError: pyspark` | wrong interpreter | activate the venv, use `python`, not `uv run` |
| `Path does not exist: data/sales` | E0 has not produced data | run `spark_clean.py`, `spark_agg.py` |
| E4 `(2013, Lost connection)` | Doris not ready or wrong port | wait for `select 1`; port is 9030 |
| E4 `no queryable replica` | `doris-data/` copied from another machine | delete `doris-data/`, restart Doris, reload |
| E5 `product_top20` mismatch | paths not semantically equivalent | keep `WHERE NOT is_special_code` on the detail path and group by `stock_code` only |
| `bench/figures` missing | `PLOT` not set | run `bash bench/plot_all.sh` |
| Figures show different values from the CSV | plotting script changed | rerun `plot_all.sh`; the scripts plot medians, matching the summary CSVs |
