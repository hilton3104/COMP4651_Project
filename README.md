# Online Retail Analytics Platform

A batch analytics platform built on three components: **Apache Spark** for cleaning and
pre-aggregation, **Apache Doris** as the analytical warehouse, and **Apache Superset** for the
dashboards. The project also contains a benchmark suite that compares each design choice against a
simpler alternative (pandas, DuckDB, and aggregation inside the warehouse).

```
online_retail.csv  (48 MB, 541,909 rows)
      |  spark_clean.py    cast, deduplicate, split sales / returns, write Parquet
      v
data/sales, data/returns
      |  spark_agg.py      three pre-aggregated tables
      v
data/agg_month_country       (302 rows)
data/agg_daily_hour_country  (4,940 rows)
data/agg_month_country_product (65,929 rows)
      |  doris/load_to_doris.sh   Stream Load into Apache Doris
      v
Apache Doris  (MySQL protocol on :9030)
      |  SQL
      v
Apache Superset  (:8088)
```

## Tech stack

| Layer | Component | Version | Role |
|---|---|---|---|
| Batch processing | Apache Spark (PySpark) | 3.5.1 | Cleaning, deduplication, pre-aggregation |
| Warehouse | Apache Doris (all-in-one) | 4.1.3 | Columnar storage, MySQL-protocol SQL endpoint |
| BI / dashboards | Apache Superset | 3.1.0 | Charts and dashboards over Doris |

Evaluation-only baselines (not part of the application): **pandas 2.3.3** and **DuckDB 1.4.5**.

Runtime requirements: **JDK 17**, **Python 3.10–3.12**, Docker with Compose v2.

## Data

Public dataset: *Online Retail* (UCI Machine Learning Repository, mirrored on Kaggle).

- Source: <https://www.kaggle.com/datasets/ulrikthygepedersen/online-retail-dataset>
- 541,909 transaction lines from a UK online retailer, December 2010 to December 2011.
- `online_retail.csv` is included in this submission so the pipeline can be reproduced without a
  Kaggle account. It is not produced by this project.

## Project structure

```
.
├── README.md                     this file
├── RUNBOOK.md                    step-by-step guide to run the application
├── requirements.txt              Python dependencies (pinned)
├── docker-compose.yaml           Doris (all-in-one) + Superset
├── online_retail.csv             input data (public dataset, 48 MB)
├── spark_clean.py                ETL step 1: clean, deduplicate, split sales / returns
├── spark_agg.py                  ETL step 2: build the three pre-aggregated tables
├── spark_info.py                 optional profiling of the raw CSV (writes nothing)
├── doris/
│   ├── ddl.sql                   warehouse schema: duplicate/aggregate keys, partitions, buckets
│   └── load_to_doris.sh          TRUNCATE + Stream Load + row-count and sum verification
└── bench/                        benchmark suite (separate from the application)
    ├── readme.md                 what each experiment measures
    ├── runbook.md                step-by-step guide to run the benchmarks
    ├── run_all.sh                runs E0-E5 in order, writes to bench/results/
    ├── plot_all.sh               regenerates every figure into bench/figures/
    ├── collect_results.sh        prints a manifest of bench/results/
    ├── pipeline_bench.py         shared runner for the E0 pipeline timings
    ├── run_clean_bench.py        E0: cost of spark_clean.py
    ├── run_agg_bench.py          E0: cost of spark_agg.py
    ├── clean_timed.py            timed copy of spark_clean.py (prints one JSON line)
    ├── agg_timed.py              timed copy of spark_agg.py
    ├── pandasVsSpark/            E1-E3 and their figures
    │   ├── memwatch.py           peak RSS helper (ru_maxrss / VmHWM)
    │   ├── pandas_agg_probe.py   single-process pandas aggregation
    │   ├── spark_agg_probe.py    Spark aggregation (master / factor / event log configurable)
    │   ├── run_three_way.py      E1 engine comparison
    │   ├── run_scaling.py        E2 1x / 3x / 10x scaling
    │   ├── run_cores.py          E3 core sweep
    │   ├── eventlog_summary.py   parses Spark event logs into task counts per stage
    │   └── plot_*.py             figures for E0-E3
    └── serving/                  E4-E5
        ├── doris_query_time.py   E4: Doris latency over the MySQL protocol
        ├── duckdb_query_time.py  E4: DuckDB latency in-process
        ├── e5_preagg_vs_detail.py E5: pre-aggregated tables vs aggregating the detail table
        └── plot_serving.py       figures for E4-E5
```

Generated at run time (not in this repository): `data/`, `doris-data/`, `superset-home/`,
`bench/results/`, `bench/figures/`.

## Running the project

The work splits into two parts.

**1. The application (pipeline + warehouse + dashboards)** — follow **[RUNBOOK.md](RUNBOOK.md)**.
Every command there is executed on the EC2 instance over SSH.
It covers the Python environment, the two Spark jobs, starting Doris and Superset, loading the
warehouse, verifying the row counts and totals, and connecting Superset to Doris.

**2. The benchmarks** — follow **[bench/runbook.md](bench/runbook.md)** (the experiment index is in
[bench/readme.md](bench/readme.md)). The suite runs E0-E5 and writes every CSV to `bench/results/`
and every figure to `bench/figures/`.

## Recommended machine

Both parts were developed and measured on a single cloud instance:

| Setting | Value |
|---|---|
| Instance | AWS EC2 `t3.large` (2 vCPU, 8 GB) — or any 2+ vCPU / 8 GB machine |
| OS | Ubuntu 24.04 LTS or 26.04 LTS |
| Disk | **32 GiB** or more (Docker images for Doris and Superset need ~10 GiB) |
| JDK | OpenJDK 17 |
| Python | 3.10–3.12 (Ubuntu 26.04 ships 3.14; create a 3.12 venv, see the runbook) |

Everything - Spark, Doris and Superset - runs on the instance. Your laptop is only used to copy the
project over and to open Superset in a browser (directly or through an SSH tunnel), so no local
installation is required. If you prefer to run the pipeline on a macOS laptop instead, install
`openjdk@17` and Docker Desktop; the remaining commands are identical.

## Dataset attribution

*Online Retail* dataset, UCI Machine Learning Repository / Kaggle
(<https://www.kaggle.com/datasets/ulrikthygepedersen/online-retail-dataset>). Used here for academic
coursework; the data is not redistributed as part of any model or derivative work.
