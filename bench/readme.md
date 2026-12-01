# Benchmarks

Six experiments (E0-E5) measure the pipeline and compare each design choice against a simpler
alternative. Every run happens on **one machine**; all comparisons are made within a session, because
the instance is burstable and absolute numbers move between sessions.

Step-by-step instructions live in [runbook.md](runbook.md). This file describes what each experiment
measures.

## Experiments

| # | Script | Question | Variable | Main metrics | Output |
|---|---|---|---|---|---|
| **E0** | `run_clean_bench.py`, `run_agg_bench.py` | What does the Spark pipeline cost? | - | external / start-up / work / overhead | `clean_times_*.csv`, `agg_times_*.csv` |
| **E1** | `pandasVsSpark/run_three_way.py` | Is a distributed engine worth it at this size? | pandas vs Spark `local[1]` vs `local[*]` | time, peak RSS | `three_way*.csv` |
| **E2** | `pandasVsSpark/run_scaling.py` | Does the ranking flip as data grows? | 1x / 3x / 10x rows | work time, peak RSS | `scaling_*.csv` |
| **E3** | `pandasVsSpark/run_cores.py` | Do more cores help? | 1 vs 2 cores | work time, speed-up, tasks per stage | `cores_*.csv`, `eventlog_summary.txt` |
| **E4** | `serving/doris_query_time.py`, `serving/duckdb_query_time.py` | Which serving engine is faster? | Doris vs DuckDB, same SQL | p50 / p95, CPU per query, memory | `latency_*_{doris,duckdb}.csv` |
| **E5** | `serving/e5_preagg_vs_detail.py` | Where should aggregation happen? | pre-aggregated tables vs detail table | p50 / p95, correctness | `e5_*.csv` |

All CSV files go to **`bench/results/`**; all figures go to **`bench/figures/`**. Both directories are
generated and are not tracked in git.

## Metrics

### Batch experiments (E0-E3)

- `external_s` — wall time of the child process, from launch to exit (includes Python start-up,
  imports and `spark.stop()`).
- `startup_s` — time to build the Spark session (`getOrCreate`).
- `data_s` — work performed after the session is ready.
- `overhead_s` — `external - startup - data`.
- Each configuration runs one warm-up plus N measured runs; we report the median and keep min/max.
  Configurations are interleaved within a repetition so that slow drift affects all of them equally.

Memory is the peak resident set size reported by the operating system:

| Engine | Source | Unit |
|---|---|---|
| pandas | `resource.getrusage(...).ru_maxrss` | MiB |
| Spark | `/proc/<pid>/status` → `VmHWM` on Linux (sampling on macOS, which has no `/proc`) | MiB |

The pandas probe also pins `pyarrow.set_cpu_count(1)`, so the Parquet decode is single-threaded and
the baseline is genuinely one core.

### Serving experiments (E4-E5)

- Doris latency is measured around `execute()` + `fetchall()`, i.e. what a client sees; it therefore
  includes the MySQL wire round trip.
- DuckDB runs in-process, so its latency is engine time only. Defaults are 2 threads, a 2 GB memory
  limit and materialised tables, matching the configuration used in the report.
- `cpu_ms_per_query` and the memory column come from Docker's cgroup counters for Doris (the whole
  FE+BE container) and from the process itself for DuckDB — the two are not the same scope.
- E5 compares the three dashboard queries against the pre-aggregated tables (Path A) and against the
  `sales` detail table (Path B). The product query uses `WHERE NOT is_special_code` on Path B so the
  two paths are semantically equivalent, and the result check compares the ordered list of
  `(stock_code, revenue)` pairs.

## Environment used for the reported numbers

| Setting | Value |
|---|---|
| Instance | AWS EC2 `t3.large` (2 vCPU, 8 GB) |
| OS | Ubuntu 26.04 LTS |
| Disk | 32 GiB |
| JDK | OpenJDK 17.0.21 |
| Python | 3.12 |
| Spark / Doris / DuckDB | 3.5.1 (`local[*]`, 16 shuffle partitions) / 4.1.3 (all-in-one) / 1.4.5 |

## Known limitations

1. Single node only: Spark in `local[*]`, Doris as an all-in-one container, DuckDB in-process.
2. `t3.large` is burstable. Run-to-run drift within a session is around ±10%, and up to ~50% across
   sessions (one earlier run moved from 16.3 s to 24.6 s end to end), so only medians are reported.
3. Spark's `countDistinct` requires a shuffle while pandas computes `nunique` in memory; this is a
   large part of the E1/E2 gap.
4. At this data size the scan stage runs as a single task and the aggregation stage uses very few
   tasks; adding a second core doubles the task count and the CPU time but not the speed. The
   evidence is in `results/eventlog_summary.txt`.
5. Doris latency includes the wire round trip and DuckDB's does not; their memory figures cover
   different scopes.
