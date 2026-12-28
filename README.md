[Português](README.pt-BR.md) | **English**

# spark-rust `v1.0.0`

A high-performance, **Apache Spark 4.3.0–compatible** data engine written in
Rust, with **no JVM required**. Existing Spark clients connect to it over
**Spark Connect** and get the same results, types, errors and column names as
Apache Spark 4.3.0—at a fraction of the latency and memory footprint. It runs
on a single machine or as a distributed cluster and includes a Databricks-style
lakehouse platform: Unity Catalog, declarative pipelines, jobs, ingestion and a
web UI.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

(spark.read.parquet("s3://bucket/sales/")
      .where("country = 'BR'")
      .groupBy("store").agg(F.sum("amount").alias("total"))
      .orderBy(F.desc("total"))
      .show())
```

## Highlights in `v1.0.0`

- **Spark SQL & DataFrames (Spark 4.3.0 parity)** on Apache DataFusion and
  Apache Arrow: ANSI arithmetic & overflow semantics, decimals, dates/timestamps
  and time zones, windows, generators & `LATERAL`, JSON/XML, arrays/maps/structs,
  Unicode collations (ICU4X), Avro (all 6 codecs, `avroSchema`/`avroSchemaUrl`),
  Protobuf (including `Any` and Google Well-Known Types), sketches (HLL, Theta,
  Tuple, KLL), and Spark-exact output column names and error classes.
- **Full Spark Connect 4.3.0 server**: 100% of `CommandType` and `RelType`
  variants—including ZSTD-compressed plans, reattachable execution
  (`ReattachExecute`/`ReleaseExecute`), `sameSemantics`/`semanticHash`,
  `addArtifacts`, schema analysis, catalog commands, Python Data Source API
  (read & write), and Spark Declarative Pipelines (all 9 subcommands, including
  AUTO CDC SCD1/SCD2). PySpark, Scala/Java and other Connect clients work
  unchanged.
- **Files, lakehouse formats & object storage**: Parquet, CSV, JSON, ORC, Avro,
  XML, text, Arrow, **Delta Lake**, **Apache Iceberg** and JDBC on local disk,
  `s3://`, `gs://`, `abfss://` and `oci://`—with zero Hadoop dependencies.
  Delta and Iceberg commits on object storage are atomic, and `k=v/` partition
  directories are auto-discovered on read.
- **Structured Streaming**: watermarks, tumbling/sliding/session windows,
  stream-stream joins (inner/outer/semi), and crash-safe checkpoints on local
  disk and object storage (`s3://`, `gs://`, `abfss://`).
- **MLlib, GraphX & Python workers**:
  - **MLlib**: streaming partition-parallel training (`LinearRegression` via
    TSQR, `KMeans`, `NaiveBayes`) plus full estimator parity (`LinearSVC`,
    `LogisticRegression`, `RandomForest`, `GBT`, `MLP`, `GLR`, `OneVsRest`,
    feature transformers) and bidirectional Spark 4.3.0 Parquet model
    persistence.
  - **GraphX**: distributed BSP/Pregel execution over in-process and TCP
    transports with sender-side combiners.
  - **Python UDFs & RDD**: scalar, Arrow and pandas UDFs, `mapInPandas`,
    `applyInPandas`, UDTFs and `python/spark_rust_rdd.py` running in parallel
    Python workers, including distributed execution on Ballista executors via
    HMAC-authenticated codecs.
- **Cluster & high availability**: master + workers (Apache Ballista), Arrow
  Flight shuffle, active leader failover cache with idempotent `WriteCommitLedger`
  recovery, and ready-to-use Docker Compose and Kubernetes manifests—no YARN,
  Hadoop or ZooKeeper.
- **Lakehouse platform**: Unity Catalog (grants, groups, owners, row filters,
  column masks, lineage, personal access tokens and `admin`/`writer`/`reader`
  RBAC), Lakeflow-style declarative pipelines with expectations and CDC, DAG
  jobs with retries and cron, managed incremental ingestion, and a web UI.
  → [platform](docs/en/platform.md)
- **Optional plugins**:
  - **JVM bridge** (`plugins/jvm-bridge`): run legacy Java/Scala UDFs, JARs,
    Hadoop RDD formats (`saveAsHadoop*`/`saveAsSequenceFile`), external
    commands and existing JVM Spark Connect apps out-of-process, locally or on
    the cluster. → [legacy JVM code](docs/en/legacy-jvm.md)
  - **DuckDB & DuckLake**: query DuckLake tables (with time travel) and run
    DuckDB workloads via the external `duckdb` plugin.
    → [DuckDB and DuckLake](docs/en/duckdb.md)

## Benchmarks (`v1.0.0`)

Measured sequentially with **equal resources** (**4 CPU cores** via
`taskset -c 0-3`, **3 GB RAM** via cgroup `MemoryMax=3G`, Intel Core i7-6820HQ),
median of 5 runs after 1 warm-up. All **14 queries produced identical results**
across all three engines. `spark-rust` times include the full **Spark Connect
gRPC + Arrow** client-server round trip, while Spark and DuckDB ran in-process:

| Query | Spark 4.3.0 | spark-rust `v1.0.0` | DuckDB 1.5.3 | vs. Spark | vs. DuckDB |
|---|---:|---:|---:|---:|---:|
| aggregate, 10M rows | 222 ms | **36 ms** | 73 ms | **6.3×** | **2.0×** |
| `GROUP BY` 1,000 keys, 10M rows | 267 ms | **52 ms** | 248 ms | **5.1×** | **4.7×** |
| `GROUP BY` 1M keys, 10M rows | 1,646 ms | **355 ms** | 1,049 ms | **4.6×** | **3.0×** |
| join 5M × 1.7M | 1,205 ms | **86 ms** | 252 ms | **14.0×** | **2.9×** |
| sort 10M, `LIMIT 5` | 364 ms | **49 ms** | 232 ms | **7.4×** | **4.7×** |
| string `concat` + `LIKE`, 5M rows | 366 ms | **100 ms** | 363 ms | **3.6×** | **3.6×** |
| Parquet join 5M × 100k + aggregate | 375 ms | **62 ms** | 115 ms | **6.0×** | **1.8×** |
| Parquet sort 5M, `LIMIT 10` | 331 ms | **14 ms** | 53 ms | **23.3×** | **3.7×** |
| Parquet write 5M rows (Snappy) | 766 ms | **474 ms** | 706 ms | **1.6×** | **1.5×** |
| **Peak RSS (`VmHWM`, full suite)** | 2,490 MB | **282 MB** | 798 MB | **8.8× less** | **2.8× less** |

- Fastest on **13 of 14 queries** overall (**10 of 10** over `range()` and
  **3 of 4** over Parquet).
- Faster than Apache Spark 4.3.0 on **14 of 14 queries** (1.2× to 23.3×), with
  **8.8× lower peak memory**.
- Full 14-query tables, methodology and caveats:
  [compatibility and benchmarks](docs/en/compatibility.md).

## Quick start

### Single node

```bash
cargo build --release -p spark-rust
target/release/connect                         # Spark Connect on 127.0.0.1:15002
```

### Local cluster

```bash
target/release/master &                        # Web UI on http://127.0.0.1:8080
target/release/worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 target/release/connect
```

### Docker Compose

```bash
deploy/docker/build.sh
SPARK_RUST_TOKEN=... docker compose -f deploy/docker/compose.yaml up
```

## Documentation

| Guide | Covers |
|---|---|
| [Getting started](docs/en/getting-started.md) | building, local & cluster mode, Python UDFs |
| [Deployment](docs/en/deployment.md) | bare metal, Docker, Kubernetes, object storage, security, env vars |
| [Compatibility and benchmarks](docs/en/compatibility.md) | Spark 4.3.0 parity matrix, full benchmark tables, Avro/Protobuf/collations |
| [Legacy JVM code](docs/en/legacy-jvm.md) | Java/Scala UDFs, JARs, Hadoop RDD writers, JVM Connect apps |
| [DuckDB and DuckLake](docs/en/duckdb.md) | DuckLake time-travel tables and DuckDB queries |
| [Platform](docs/en/platform.md) | Unity Catalog, declarative pipelines, DAG jobs, ingestion, web UI |
| [Architecture](docs/en/architecture.md) | workspace crates, execution engine and query lifecycle |

Per-function audit logs and inventories live in
[`docs/spark-4.3-compatibility.md`](docs/spark-4.3-compatibility.md),
[`compat/spark-4.3.0/`](compat/spark-4.3.0/SOURCES.md) and
[`docs/roadmap.md`](docs/roadmap.md).

## Accepted architectural differences

- **RDD / `SparkContext`**: Spark Connect does not include RDD APIs;
  `python/spark_rust_rdd.py` covers the common RDD surface over DataFrames, and
  generic Hadoop formats (`saveAsHadoop*`, `saveAsSequenceFile`) run through
  the optional [JVM bridge](docs/en/legacy-jvm.md).
- **`EXPLAIN` & unordered row order**: `EXPLAIN` prints DataFusion physical and
  logical plans rather than Catalyst/JVM codegen, and queries without
  `ORDER BY` use spark-rust's own deterministic row ordering.
- **Unicode collations**: backed by ICU4X (Spark uses ICU4J); all 20 audited
  locales/collations and 14 expressions match Spark 4.3.0, though minor ICU
  version table differences may exist outside the audited matrix
  ([details](docs/en/compatibility.md)).
