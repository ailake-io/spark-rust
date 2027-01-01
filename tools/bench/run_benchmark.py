#!/usr/bin/env python3
"""Equal-resource benchmark: Apache Spark 4.3.0 vs spark-rust vs DuckDB.

Measures 14 queries (10 generated via range() + 4 Parquet read/write) sequentially
under identical CPU/RAM limits (e.g. 4 cores via `taskset -c 0-3` and 3 GB via
`systemd-run --user --scope -p MemoryMax=3G`), taking the median of N timed runs
after 1 warm-up, verifying identical outputs across all three engines, and
recording peak RSS (`VmHWM`) from `/proc/<pid>/status`.
"""

import argparse
import decimal
import json
import math
import os
import shutil
import statistics
import time
from pathlib import Path


def norm_val(v):
    if isinstance(v, decimal.Decimal):
        return int(v) if v == int(v) else float(v)
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, (int, str, bool)) or v is None:
        return v
    return str(v)


def norm_rows(rows):
    return [[norm_val(c) for c in r] for r in rows]


def read_vmhwm_mb(pid):
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    kb = int(line.split()[1])
                    return round(kb / 1024.0, 1)
    except Exception:
        return None
    return None


RANGE_QUERIES = [
    (
        "q01_agg_10m",
        "aggregate, 10M rows",
        "SELECT count(*), sum(id), avg(id), min(id), max(id) FROM range(10000000)",
        "SELECT count(*), sum(id), avg(id), min(id), max(id) FROM range(10000000) r(id)",
    ),
    (
        "q02_gb_1k_10m",
        "GROUP BY 1,000 keys, 10M rows",
        "SELECT count(*), sum(s) FROM (SELECT id % 1000 AS k, sum(id) AS s FROM range(10000000) GROUP BY id % 1000)",
        "SELECT count(*), sum(s) FROM (SELECT id % 1000 AS k, sum(id) AS s FROM range(10000000) r(id) GROUP BY id % 1000)",
    ),
    (
        "q03_gb_1m_10m",
        "GROUP BY 1M keys, 10M rows",
        "SELECT count(*), sum(s) FROM (SELECT id % 1000000 AS k, sum(id) AS s FROM range(10000000) GROUP BY id % 1000000)",
        "SELECT count(*), sum(s) FROM (SELECT id % 1000000 AS k, sum(id) AS s FROM range(10000000) r(id) GROUP BY id % 1000000)",
    ),
    (
        "q04_join_5m_17m",
        "join 5M x 1.7M",
        "SELECT count(*), sum(a.id + b.id) FROM range(5000000) a JOIN range(0, 5000000, 3) b ON a.id = b.id",
        "SELECT count(*), sum(a.id + b.id) FROM range(5000000) a(id) JOIN range(0, 5000000, 3) b(id) ON a.id = b.id",
    ),
    (
        "q05_distinct_10m",
        "count(DISTINCT), 10M rows",
        "SELECT count(DISTINCT id % 100000) FROM range(10000000)",
        "SELECT count(DISTINCT id % 100000) FROM range(10000000) r(id)",
    ),
    (
        "q06_sort_10m_lim5",
        "sort 10M, LIMIT 5",
        "SELECT id, (id * 31) % 1000000 AS v FROM range(10000000) ORDER BY v DESC, id ASC LIMIT 5",
        "SELECT id, (id * 31) % 1000000 AS v FROM range(10000000) r(id) ORDER BY v DESC, id ASC LIMIT 5",
    ),
    (
        "q07_window_rn_2m",
        "row_number() window, 2M rows",
        "SELECT count(*), sum(rn) FROM (SELECT id, row_number() OVER (PARTITION BY id % 1000 ORDER BY id DESC) AS rn FROM range(2000000)) WHERE rn <= 3",
        "SELECT count(*), sum(rn) FROM (SELECT id, row_number() OVER (PARTITION BY id % 1000 ORDER BY id DESC) AS rn FROM range(2000000) r(id)) WHERE rn <= 3",
    ),
    (
        "q08_str_concat_like_5m",
        "string concat + LIKE, 5M rows",
        "SELECT count(*) FROM range(5000000) WHERE concat('user_', CAST(id AS STRING)) LIKE '%999%'",
        "SELECT count(*) FROM range(5000000) r(id) WHERE concat('user_', CAST(id AS VARCHAR)) LIKE '%999%'",
    ),
    (
        "q09_cte_filter_20m",
        "CTE + filter, 20M rows",
        "WITH t AS (SELECT id, id % 7 AS m FROM range(20000000)) SELECT count(*), sum(id) FROM t WHERE m = 3",
        "WITH t AS (SELECT id, id % 7 AS m FROM range(20000000) r(id)) SELECT count(*), sum(id) FROM t WHERE m = 3",
    ),
    (
        "q10_agg_50m",
        "aggregate, 50M rows",
        "SELECT count(*), sum(id), min(id), max(id) FROM range(50000000)",
        "SELECT count(*), sum(id), min(id), max(id) FROM range(50000000) r(id)",
    ),
]

PARQUET_QUERIES = [
    (
        "p01_pq_filter_gb_5m",
        "Parquet filter + GROUP BY 1,000 keys, 5M rows",
        "SELECT count(*), sum(s) FROM (SELECT k, sum(val) AS s FROM fact WHERE id % 2 = 0 GROUP BY k)",
    ),
    (
        "p02_pq_join_5m_100k",
        "Parquet join 5M x 100k + aggregate",
        "SELECT count(*), sum(f.val + d.weight) FROM fact f JOIN dim d ON f.dim_id = d.dim_id",
    ),
    (
        "p03_pq_sort_5m_lim10",
        "Parquet sort 5M, LIMIT 10",
        "SELECT id, val FROM fact ORDER BY val DESC, id ASC LIMIT 10",
    ),
]

def make_bigdata_queries(bd_rows: int):
    tag = f"{bd_rows // 1_000_000}M"
    return [
        (
            "bd01_scan_gb",
            f"BigData Parquet {tag} filter + GROUP BY 5k keys",
            "SELECT count(*), sum(total_amt), max(max_amt) FROM (SELECT region_id, category_id, count(*) AS cnt, sum(amount) AS total_amt, max(amount) AS max_amt FROM big_fact WHERE ts_day >= 180 GROUP BY region_id, category_id)",
        ),
        (
            "bd02_star_join",
            f"BigData Parquet {tag} 3-way star join + agg",
            "SELECT count(*), sum(rev) FROM (SELECT r.region_name, c.dept_id, sum(f.amount * c.margin) AS rev FROM big_fact f JOIN big_cat c ON f.category_id = c.category_id JOIN big_reg r ON f.region_id = r.region_id GROUP BY r.region_name, c.dept_id)",
        ),
        (
            "bd03_topk",
            f"BigData Parquet {tag} filter + Top-20 sort",
            "SELECT id, region_id, category_id, amount FROM big_fact WHERE region_id IN (1, 3, 5, 7) ORDER BY amount DESC, id ASC LIMIT 20",
        ),
    ]


def prepare_parquet(datadir: Path, bigdata: bool = False, bigdata_rows: int = 50_000_000):
    import duckdb

    fact_dir = datadir / "fact"
    dim_dir = datadir / "dim"
    shutil.rmtree(fact_dir, ignore_errors=True)
    shutil.rmtree(dim_dir, ignore_errors=True)
    fact_dir.mkdir(parents=True, exist_ok=True)
    dim_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads=4;")
    con.execute("SET memory_limit='2GB';")
    # 4 files x 1.25M rows = 5M rows total, Snappy compression
    for part in range(4):
        start = part * 1_250_000
        end = (part + 1) * 1_250_000
        out_file = fact_dir / f"part-{part:05d}.parquet"
        con.execute(
            f"""
            COPY (
                SELECT
                    id,
                    id % 1000 AS k,
                    id % 100000 AS dim_id,
                    CAST(((id * 37) % 10000) AS DOUBLE) / 10.0 AS val
                FROM range({start}, {end}) r(id)
            ) TO '{out_file}' (FORMAT PARQUET, COMPRESSION SNAPPY)
            """
        )
    dim_file = dim_dir / "part-00000.parquet"
    con.execute(
        f"""
        COPY (
            SELECT
                id AS dim_id,
                CAST((id % 500) AS DOUBLE) * 0.25 AS weight
            FROM range(100000) r(id)
        ) TO '{dim_file}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
    )
    if bigdata:
        big_fact_dir = datadir / "big_fact"
        big_cat_dir = datadir / "big_cat"
        big_reg_dir = datadir / "big_reg"
        for d in (big_fact_dir, big_cat_dir, big_reg_dir):
            shutil.rmtree(d, ignore_errors=True)
            d.mkdir(parents=True, exist_ok=True)
        # Shards of 3,125,000 rows each (16 files for 50M, 32 files for 100M).
        # Written one shard at a time so fixture creation stays below ~300 MB RAM.
        rows_per_part = 3_125_000
        num_parts = max(1, (bigdata_rows + rows_per_part - 1) // rows_per_part)
        for part in range(num_parts):
            start = part * rows_per_part
            end = min(bigdata_rows, (part + 1) * rows_per_part)
            out_file = big_fact_dir / f"part-{part:05d}.parquet"
            con.execute(
                f"""
                COPY (
                    SELECT
                        id,
                        CAST(id % 10 AS INTEGER) AS region_id,
                        CAST(id % 500 AS INTEGER) AS category_id,
                        id % 1000000 AS user_id,
                        CAST(((id * 73) % 100000) AS DOUBLE) / 100.0 AS amount,
                        CAST(id % 365 AS INTEGER) AS ts_day
                    FROM range({start}, {end}) r(id)
                ) TO '{out_file}' (FORMAT PARQUET, COMPRESSION SNAPPY)
                """
            )
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(id AS INTEGER) AS category_id,
                    CAST(id % 20 AS INTEGER) AS dept_id,
                    0.05 + CAST(id % 30 AS DOUBLE) * 0.01 AS margin
                FROM range(500) r(id)
            ) TO '{big_cat_dir / "part-00000.parquet"}' (FORMAT PARQUET, COMPRESSION SNAPPY)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(id AS INTEGER) AS region_id,
                    'region_' || CAST(id AS VARCHAR) AS region_name
                FROM range(10) r(id)
            ) TO '{big_reg_dir / "part-00000.parquet"}' (FORMAT PARQUET, COMPRESSION SNAPPY)
            """
        )
        total_mb = sum(f.stat().st_size for f in big_fact_dir.glob("*.parquet")) / (1024 * 1024)
        print(f"Prepared BigData {bigdata_rows // 1_000_000}M Parquet fixture ({total_mb:.1f} MB across {num_parts} files)", flush=True)
    print(f"Prepared Parquet fixtures in {datadir}", flush=True)


def run_timed(fn, runs=5):
    # 1 warm-up + N timed runs
    res = fn()
    times_ms = []
    for _ in range(runs):
        t0 = time.perf_counter()
        res = fn()
        t1 = time.perf_counter()
        times_ms.append(round((t1 - t0) * 1000.0, 2))
    med = round(statistics.median(times_ms), 2)
    return med, times_ms, res


def run_duckdb(datadir: Path, runs: int, out_path: Path, bigdata: bool = False, bigdata_rows: int = 50_000_000):
    import duckdb

    con = duckdb.connect()
    con.execute("SET threads=4;")
    con.execute("SET memory_limit='2500MB';")
    fact_glob = str(datadir / "fact" / "*.parquet")
    dim_glob = str(datadir / "dim" / "*.parquet")
    con.execute(f"CREATE VIEW fact AS SELECT * FROM read_parquet('{fact_glob}')")
    con.execute(f"CREATE VIEW dim AS SELECT * FROM read_parquet('{dim_glob}')")
    if bigdata:
        con.execute(f"CREATE VIEW big_fact AS SELECT * FROM read_parquet('{datadir / 'big_fact' / '*.parquet'}')")
        con.execute(f"CREATE VIEW big_cat AS SELECT * FROM read_parquet('{datadir / 'big_cat' / '*.parquet'}')")
        con.execute(f"CREATE VIEW big_reg AS SELECT * FROM read_parquet('{datadir / 'big_reg' / '*.parquet'}')")

    results = {"engine": "duckdb", "version": duckdb.__version__, "queries": {}}

    for qid, label, _spark_sql, duck_sql in RANGE_QUERIES:
        med, times, rows = run_timed(lambda sql=duck_sql: con.execute(sql).fetchall(), runs=runs)
        results["queries"][qid] = {
            "label": label,
            "median_ms": med,
            "runs_ms": times,
            "result": norm_rows(rows),
        }
        print(f"[duckdb] {qid}: {med:.1f} ms {times}", flush=True)

    for qid, label, sql in PARQUET_QUERIES:
        med, times, rows = run_timed(lambda sql=sql: con.execute(sql).fetchall(), runs=runs)
        results["queries"][qid] = {
            "label": label,
            "median_ms": med,
            "runs_ms": times,
            "result": norm_rows(rows),
        }
        print(f"[duckdb] {qid}: {med:.1f} ms {times}", flush=True)

    write_dir = datadir / "out_duckdb"
    write_sql = (
        "SELECT id, id % 1000 AS k, CAST(id AS DOUBLE) * 0.5 AS val "
        "FROM range(5000000) r(id)"
    )

    def do_write():
        shutil.rmtree(write_dir, ignore_errors=True)
        write_dir.mkdir(parents=True, exist_ok=True)
        t0 = time.perf_counter()
        con.execute(
            f"COPY ({write_sql}) TO '{write_dir / 'part-00000.parquet'}' "
            "(FORMAT PARQUET, COMPRESSION SNAPPY)"
        )
        t1 = time.perf_counter()
        return round((t1 - t0) * 1000.0, 2)

    do_write()
    w_times = [do_write() for _ in range(runs)]
    w_med = round(statistics.median(w_times), 2)
    cnt = con.execute(f"SELECT count(*) FROM read_parquet('{write_dir}/*.parquet')").fetchall()
    shutil.rmtree(write_dir, ignore_errors=True)
    results["queries"]["p04_pq_write_5m"] = {
        "label": "Parquet write 5M rows (Snappy)",
        "median_ms": w_med,
        "runs_ms": w_times,
        "result": norm_rows(cnt),
    }
    print(f"[duckdb] p04_pq_write_5m: {w_med:.1f} ms {w_times}", flush=True)

    if bigdata:
        bd_runs = min(runs, 3)
        tag = f"{bigdata_rows // 1_000_000}M"
        half_tag = f"{(bigdata_rows // 2) // 1_000_000}M"
        for qid, label, sql in make_bigdata_queries(bigdata_rows):
            med, times, rows = run_timed(lambda sql=sql: con.execute(sql).fetchall(), runs=bd_runs)
            results["queries"][qid] = {
                "label": label,
                "median_ms": med,
                "runs_ms": times,
                "result": norm_rows(rows),
            }
            print(f"[duckdb] {qid}: {med:.1f} ms {times}", flush=True)

        bd_write_dir = datadir / "out_bd_duckdb"
        bd_write_sql = (
            "SELECT id, region_id, category_id, amount * 0.9 AS net_amount "
            "FROM big_fact WHERE ts_day < 180"
        )

        def do_bd_write():
            shutil.rmtree(bd_write_dir, ignore_errors=True)
            bd_write_dir.mkdir(parents=True, exist_ok=True)
            t0 = time.perf_counter()
            con.execute(
                f"COPY ({bd_write_sql}) TO '{bd_write_dir / 'part-00000.parquet'}' "
                "(FORMAT PARQUET, COMPRESSION SNAPPY)"
            )
            t1 = time.perf_counter()
            return round((t1 - t0) * 1000.0, 2)

        do_bd_write()
        bd_w_times = [do_bd_write() for _ in range(bd_runs)]
        bd_w_med = round(statistics.median(bd_w_times), 2)
        bd_cnt = con.execute(f"SELECT count(*) FROM read_parquet('{bd_write_dir}/*.parquet')").fetchall()
        shutil.rmtree(bd_write_dir, ignore_errors=True)
        results["queries"]["bd04_etl_write"] = {
            "label": f"BigData ETL {tag} scan -> {half_tag} Parquet write",
            "median_ms": bd_w_med,
            "runs_ms": bd_w_times,
            "result": norm_rows(bd_cnt),
        }
        print(f"[duckdb] bd04_etl_write: {bd_w_med:.1f} ms {bd_w_times}", flush=True)

    results["peak_rss_mb"] = read_vmhwm_mb(os.getpid())
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"[duckdb] peak_rss_mb={results['peak_rss_mb']}", flush=True)


def run_spark_common(engine: str, spark, datadir: Path, runs: int, out_path: Path, server_pid=None, bigdata: bool = False, bigdata_rows: int = 50_000_000):
    fact_path = str(datadir / "fact")
    dim_path = str(datadir / "dim")
    spark.read.parquet(fact_path).createOrReplaceTempView("fact")
    spark.read.parquet(dim_path).createOrReplaceTempView("dim")
    if bigdata:
        spark.read.parquet(str(datadir / "big_fact")).createOrReplaceTempView("big_fact")
        spark.read.parquet(str(datadir / "big_cat")).createOrReplaceTempView("big_cat")
        spark.read.parquet(str(datadir / "big_reg")).createOrReplaceTempView("big_reg")

    results = {"engine": engine, "version": spark.version, "queries": {}}

    for qid, label, spark_sql, _duck_sql in RANGE_QUERIES:
        med, times, rows = run_timed(lambda sql=spark_sql: spark.sql(sql).collect(), runs=runs)
        results["queries"][qid] = {
            "label": label,
            "median_ms": med,
            "runs_ms": times,
            "result": norm_rows([tuple(r) for r in rows]),
        }
        print(f"[{engine}] {qid}: {med:.1f} ms {times}", flush=True)

    for qid, label, sql in PARQUET_QUERIES:
        med, times, rows = run_timed(lambda sql=sql: spark.sql(sql).collect(), runs=runs)
        results["queries"][qid] = {
            "label": label,
            "median_ms": med,
            "runs_ms": times,
            "result": norm_rows([tuple(r) for r in rows]),
        }
        print(f"[{engine}] {qid}: {med:.1f} ms {times}", flush=True)

    write_dir = datadir / f"out_{engine.replace('-', '_')}"
    write_sql = (
        "SELECT id, id % 1000 AS k, CAST(id AS DOUBLE) * 0.5 AS val FROM range(5000000)"
    )

    def do_write():
        shutil.rmtree(write_dir, ignore_errors=True)
        t0 = time.perf_counter()
        spark.sql(write_sql).write.mode("overwrite").option("compression", "snappy").parquet(str(write_dir))
        t1 = time.perf_counter()
        return round((t1 - t0) * 1000.0, 2)

    do_write()
    w_times = [do_write() for _ in range(runs)]
    w_med = round(statistics.median(w_times), 2)
    cnt = spark.read.parquet(str(write_dir)).selectExpr("count(*)").collect()
    shutil.rmtree(write_dir, ignore_errors=True)
    results["queries"]["p04_pq_write_5m"] = {
        "label": "Parquet write 5M rows (Snappy)",
        "median_ms": w_med,
        "runs_ms": w_times,
        "result": norm_rows([tuple(r) for r in cnt]),
    }
    print(f"[{engine}] p04_pq_write_5m: {w_med:.1f} ms {w_times}", flush=True)

    if bigdata:
        bd_runs = min(runs, 3)
        tag = f"{bigdata_rows // 1_000_000}M"
        half_tag = f"{(bigdata_rows // 2) // 1_000_000}M"
        for qid, label, sql in make_bigdata_queries(bigdata_rows):
            med, times, rows = run_timed(lambda sql=sql: spark.sql(sql).collect(), runs=bd_runs)
            results["queries"][qid] = {
                "label": label,
                "median_ms": med,
                "runs_ms": times,
                "result": norm_rows([tuple(r) for r in rows]),
            }
            print(f"[{engine}] {qid}: {med:.1f} ms {times}", flush=True)

        bd_write_dir = datadir / f"out_bd_{engine.replace('-', '_')}"
        bd_write_sql = (
            "SELECT id, region_id, category_id, amount * 0.9 AS net_amount "
            "FROM big_fact WHERE ts_day < 180"
        )

        def do_bd_write():
            shutil.rmtree(bd_write_dir, ignore_errors=True)
            t0 = time.perf_counter()
            spark.sql(bd_write_sql).write.mode("overwrite").option("compression", "snappy").parquet(str(bd_write_dir))
            t1 = time.perf_counter()
            return round((t1 - t0) * 1000.0, 2)

        do_bd_write()
        bd_w_times = [do_bd_write() for _ in range(bd_runs)]
        bd_w_med = round(statistics.median(bd_w_times), 2)
        bd_cnt = spark.read.parquet(str(bd_write_dir)).selectExpr("count(*)").collect()
        shutil.rmtree(bd_write_dir, ignore_errors=True)
        results["queries"]["bd04_etl_write"] = {
            "label": f"BigData ETL {tag} scan -> {half_tag} Parquet write",
            "median_ms": bd_w_med,
            "runs_ms": bd_w_times,
            "result": norm_rows([tuple(r) for r in bd_cnt]),
        }
        print(f"[{engine}] bd04_etl_write: {bd_w_med:.1f} ms {bd_w_times}", flush=True)

    if server_pid:
        results["peak_rss_mb"] = read_vmhwm_mb(server_pid)
    else:
        jvm_pid = None
        try:
            jvm_pid = int(spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid())
        except Exception:
            pass
        results["peak_rss_mb"] = read_vmhwm_mb(jvm_pid) if jvm_pid else read_vmhwm_mb(os.getpid())

    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"[{engine}] peak_rss_mb={results['peak_rss_mb']}", flush=True)


def run_spark_local(datadir: Path, runs: int, out_path: Path, bigdata: bool = False, bigdata_rows: int = 50_000_000):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[4]")
        .appName("spark-4.3.0-benchmark")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(datadir / "spark_warehouse"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run_spark_common("spark", spark, datadir, runs, out_path, bigdata=bigdata, bigdata_rows=bigdata_rows)
    finally:
        try:
            spark.stop()
        except Exception:
            pass
        os._exit(0)


def run_spark_rust(addr: str, server_pid: int, datadir: Path, runs: int, out_path: Path, bigdata: bool = False, bigdata_rows: int = 50_000_000):
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.remote(f"sc://{addr}").create()
    try:
        run_spark_common("spark-rust", spark, datadir, runs, out_path, server_pid=server_pid, bigdata=bigdata, bigdata_rows=bigdata_rows)
    finally:
        os._exit(0)


def compare_results(outdir: Path):
    spark_r = json.loads((outdir / "spark.json").read_text(encoding="utf-8"))
    rust_r = json.loads((outdir / "spark-rust.json").read_text(encoding="utf-8"))
    duck_r = json.loads((outdir / "duckdb.json").read_text(encoding="utf-8"))

    def rows_equal(a, b):
        if len(a) != len(b):
            return False
        for ra, rb in zip(a, b):
            if len(ra) != len(rb):
                return False
            for va, vb in zip(ra, rb):
                if isinstance(va, (int, float)) and isinstance(vb, (int, float)):
                    if not math.isclose(float(va), float(vb), rel_tol=1e-6, abs_tol=1e-6):
                        return False
                elif va != vb:
                    return False
        return True

    mismatches = []
    print("\n=== RESULT VERIFICATION ===")
    for qid in spark_r["queries"]:
        sr = spark_r["queries"][qid]["result"]
        rr = rust_r["queries"][qid]["result"]
        dr = duck_r["queries"][qid]["result"]
        ok_r = rows_equal(sr, rr)
        ok_d = rows_equal(sr, dr)
        status = "OK" if (ok_r and ok_d) else f"DIFF (rust={ok_r}, duck={ok_d})"
        print(f"  {qid}: {status} -> {sr[0] if len(sr) == 1 else f'{len(sr)} rows'}")
        if not (ok_r and ok_d):
            mismatches.append((qid, sr, rr, dr))

    if mismatches:
        print("\nMISMATCH DETAILS:")
        for qid, sr, rr, dr in mismatches:
            print(f"  {qid}:\n    spark={sr}\n    rust ={rr}\n    duck ={dr}")

    duck_ver = duck_r.get("version", "?")
    spark_ver = spark_r.get("version", "?")
    print("\n=== SUMMARY TABLE (median ms) ===")
    print(f"{'Query':48s} | {'Spark ' + spark_ver:>10s} | {'spark-rust':>10s} | {'DuckDB ' + duck_ver:>12s} | {'vs Spark':>8s} | {'vs Duck':>8s}")
    print("-" * 112)
    for qid, q in spark_r["queries"].items():
        sm = q["median_ms"]
        rm = rust_r["queries"][qid]["median_ms"]
        dm = duck_r["queries"][qid]["median_ms"]
        vs_s = sm / rm if rm > 0 else 0
        vs_d = dm / rm if rm > 0 else 0
        print(f"{q['label']:48s} | {sm:10.1f} | {rm:10.1f} | {dm:12.1f} | {vs_s:7.2f}x | {vs_d:7.2f}x")

    print("\n=== PEAK RSS (VmHWM, MB) ===")
    print(f"  Spark {spark_ver:6s}: {spark_r.get('peak_rss_mb')} MB")
    print(f"  spark-rust  : {rust_r.get('peak_rss_mb')} MB")
    print(f"  DuckDB {duck_ver:5s}: {duck_r.get('peak_rss_mb')} MB")


def main():
    p = argparse.ArgumentParser(description="Spark 4.3.0 vs spark-rust vs DuckDB benchmark")
    p.add_argument("--prepare", action="store_true")
    p.add_argument("--engine", choices=["duckdb", "spark", "spark-rust"])
    p.add_argument("--compare", action="store_true")
    p.add_argument("--datadir", type=Path, required=True)
    p.add_argument("--outdir", type=Path)
    p.add_argument("--out", type=Path)
    p.add_argument("--addr", default="127.0.0.1:15099")
    p.add_argument("--server-pid", type=int, default=0)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--bigdata", action="store_true", help="Also run multi-file BigData Parquet queries")
    p.add_argument("--bigdata-rows", type=int, default=50_000_000, help="Row count for BigData fixture (default 50M)")
    args = p.parse_args()

    if args.prepare:
        prepare_parquet(args.datadir, bigdata=args.bigdata, bigdata_rows=args.bigdata_rows)
    elif args.compare:
        compare_results(args.outdir)
    elif args.engine == "duckdb":
        run_duckdb(args.datadir, args.runs, args.out, bigdata=args.bigdata, bigdata_rows=args.bigdata_rows)
    elif args.engine == "spark":
        run_spark_local(args.datadir, args.runs, args.out, bigdata=args.bigdata, bigdata_rows=args.bigdata_rows)
    elif args.engine == "spark-rust":
        run_spark_rust(args.addr, args.server_pid, args.datadir, args.runs, args.out, bigdata=args.bigdata, bigdata_rows=args.bigdata_rows)


if __name__ == "__main__":
    main()
