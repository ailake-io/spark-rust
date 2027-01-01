# Reproducible Benchmarks (`Spark 4.3.0` vs. `spark-rust` vs. `DuckDB`)

This directory contains the exact 18-query suite (14 standard + 4 Big Data
Parquet) used for the tables in
[README.md](../../README.md), [README.pt-BR.md](../../README.pt-BR.md),
[docs/en/compatibility.md](../../docs/en/compatibility.md), and
[docs/pt/compatibilidade.md](../../docs/pt/compatibilidade.md).

## Queries

1. `q01_agg_10m` — `SELECT count(*), sum(id), avg(id), min(id), max(id) FROM range(10000000)`
2. `q02_gb_1k_10m` — `GROUP BY id % 1000` over `range(10000000)`
3. `q03_gb_1m_10m` — `GROUP BY id % 1000000` over `range(10000000)`
4. `q04_join_5m_17m` — equi-join `range(5000000)` × `range(0, 5000000, 3)`
5. `q05_distinct_10m` — `SELECT count(DISTINCT id % 100000) FROM range(10000000)`
6. `q06_sort_10m_lim5` — `ORDER BY (id * 31) % 1000000 DESC, id ASC LIMIT 5` over 10M rows
7. `q07_window_rn_2m` — `row_number() OVER (PARTITION BY id % 1000 ORDER BY id DESC)` + `WHERE rn <= 3` over 2M rows
8. `q08_str_concat_like_5m` — `concat('user_', CAST(id AS STRING)) LIKE '%999%'` over 5M rows
9. `q09_cte_filter_20m` — `WITH t AS (SELECT id, id % 7 AS m FROM range(20000000)) SELECT count(*), sum(id) FROM t WHERE m = 3` (only 1/7 of rows reach the aggregation)
10. `q10_agg_50m` — `SELECT count(*), sum(id), min(id), max(id) FROM range(50000000)` (no `avg(id)`, runs after JVM JIT warm-up from queries 1–9)
11. `p01_pq_filter_gb_5m` — Parquet filter `id % 2 = 0` + `GROUP BY k` (1,000 keys, 5M rows)
12. `p02_pq_join_5m_100k` — Parquet join 5M fact × 100k dim + aggregate
13. `p03_pq_sort_5m_lim10` — Parquet `ORDER BY val DESC, id ASC LIMIT 10` (5M rows)
14. `p04_pq_write_5m` — Parquet Snappy write of 5M rows

## Running

```bash
chmod +x tools/bench/run.sh
tools/bench/run.sh
```

To also run the multi-file Big Data Parquet workload (default 50M rows / 16
Snappy files / ~1.1 GB on disk, or 100M rows / 32 Snappy files / ~2.2 GB on
disk via `BIGDATA_ROWS=100000000`: multi-key `GROUP BY`, 3-way star-schema
join, Top-20 global sort, and full scan → 50% Parquet ETL write, all streaming
within the 3 GB memory cap):

```bash
BIGDATA=1 tools/bench/run.sh
# Or the 100M-row Big Data suite published in the v1.0.1 README:
BIGDATA=1 BIGDATA_ROWS=100000000 tools/bench/run.sh
```

Each engine runs sequentially under **4 CPU cores** (`taskset -c 0-3`) and
**3 GB RAM** (`systemd-run --user --scope -p MemoryMax=3G`). Each query runs
1 warm-up + 5 timed iterations (median reported; 3 iterations for Big Data
queries), outputs are verified for numerical/exact equality across all three
engines, and peak RSS (`VmHWM`) is read from `/proc/<pid>/status`.
