[Português](README.pt-BR.md) | **English**

# spark-rust

A Spark 4.3.0–compatible data engine written in Rust, with no JVM. Existing
Spark clients connect to it over **Spark Connect** and get the same results
and the same column names as Apache Spark 4.3.0. It runs on one machine or as
a cluster, and comes with a Databricks-style platform: Unity Catalog,
declarative pipelines, jobs and ingestion.

```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

(spark.read.parquet("s3://bucket/sales/")
      .where("country = 'BR'")
      .groupBy("store").agg(F.sum("amount").alias("total"))
      .orderBy(F.desc("total"))
      .show())
```

## What it does

- **Spark SQL and DataFrames** on Apache DataFusion and Arrow, following
  Spark 4.3.0 semantics: ANSI types and division, decimals, dates and time
  zones, windows, generators, JSON, arrays/maps/structs, `GROUP BY` ordinals,
  Spark's output column names.
- **Spark Connect 4.3.0 server**: PySpark, the Scala/Java client and other
  Connect clients work unchanged, including `addArtifacts`, `explain`, schema
  analysis, catalog commands and sessions.
- **Files and storage**: Parquet, CSV, JSON, ORC, Avro, text, Arrow, Delta and
  Iceberg tables, JDBC; read and written on local disk, `s3://`, `gs://`,
  `abfss://` and `oci://`, with no Hadoop. Delta and Iceberg commits on object storage are
  atomic; `k=v/` partition directories are discovered on read, as in Spark.
  Ingestion, pipelines and `CREATE TABLE ... LOCATION` in Unity Catalog work
  on buckets too.
- **Python UDFs**: scalar, Arrow and pandas UDFs, `mapInPandas`,
  `applyInPandas` and UDTFs in Python worker processes.
- **Legacy JVM code, optional**: Java/Scala UDFs, JARs and existing Spark
  Connect JVM apps run through an out-of-process JVM bridge, on the cluster
  too. → [legacy JVM code](docs/en/legacy-jvm.md)
- **DuckDB and DuckLake, optional**: read DuckLake tables (with time travel)
  and run DuckDB queries through an external `duckdb` plugin.
  → [DuckDB and DuckLake](docs/en/duckdb.md)
- **Cluster**: master + workers (Apache Ballista), Arrow Flight shuffle,
  Docker Compose and Kubernetes manifests; no YARN, Hadoop or ZooKeeper.
- **Platform**: Unity Catalog with grants, groups, owners, row filters,
  column masks and lineage; users with personal access tokens and
  admin / writer / reader profiles (restricted Spark Connect sessions for
  non-administrators); Lakeflow-style
  declarative pipelines with expectations and CDC, jobs with DAGs, retries
  and cron, managed incremental ingestion, and a web UI.
  → [platform](docs/en/platform.md)

## How it compares

Same 24 queries on Spark 4.3.0 and spark-rust: same values and same column
names. Benchmark with equal resources (4 cores, 3 GB each), median of 5 runs:

| Query | Spark 4.3.0 | spark-rust | DuckDB |
|---|---:|---:|---:|
| `GROUP BY` 1M keys, 10M rows | 1,065 ms | **181 ms** | 617 ms |
| join 5M × 1.7M | 983 ms | **92 ms** | 203 ms |
| window, 2M rows | 514 ms | **152 ms** | 176 ms |
| aggregate, 50M rows | **65 ms** | 171 ms | 602 ms |

spark-rust was fastest on 7 of 10 queries. Full table, setup and caveats:
[compatibility and benchmarks](docs/en/compatibility.md).

## Quick start

```bash
cargo build --release -p spark-rust
target/release/connect                         # Spark Connect on 127.0.0.1:15002
```

Cluster on one machine:

```bash
target/release/master &                        # UI on http://127.0.0.1:8080
target/release/worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 target/release/connect
```

Docker: `deploy/docker/build.sh && SPARK_RUST_TOKEN=... docker compose -f deploy/docker/compose.yaml up`.

## Documentation

| | |
|---|---|
| [Getting started](docs/en/getting-started.md) | build, local and cluster mode, Python UDFs |
| [Deployment](docs/en/deployment.md) | machines, Docker, Kubernetes, object storage, security, environment variables |
| [Compatibility and benchmarks](docs/en/compatibility.md) | comparison with Spark 4.3.0 and DuckDB |
| [Legacy JVM code](docs/en/legacy-jvm.md) | Java/Scala UDFs, JARs, JVM apps |
| [DuckDB and DuckLake](docs/en/duckdb.md) | DuckLake tables and DuckDB queries |
| [Platform](docs/en/platform.md) | Unity Catalog, pipelines, jobs, ingestion, UI |
| [Architecture](docs/en/architecture.md) | components and query path |

Detailed per-function notes and the development log are in
[`docs/`](docs/spark-4.3-compatibility.md) and [`docs/roadmap.md`](docs/roadmap.md).

## Not supported yet / accepted differences

- `SparkContext`/RDD code beyond the common subset in `python/spark_rust_rdd.py`
  (partition numbers; Hadoop formats run through the optional [JVM bridge](docs/en/legacy-jvm.md)).
- `EXPLAIN` output describes DataFusion physical/logical operators rather than
  Catalyst/JVM codegen, and row order without `ORDER BY` is deterministic in
  spark-rust rather than matching Spark's filesystem-size file ordering.
- Unicode collations use ICU4X (Spark uses ICU4J); covered locales and rules
  match Spark 4.3.0, while fine-grained collation data differences between ICU
  versions may remain outside the audited matrix
  (details in [compatibility and benchmarks](docs/en/compatibility.md)).
