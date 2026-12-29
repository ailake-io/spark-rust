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

- **Spark SQL & DataFrames (Spark 4.3.0 compatibility)** on Apache DataFusion and
  Apache Arrow: ANSI arithmetic & overflow semantics, decimals, dates/timestamps
  and time zones, windows, generators & `LATERAL` (decorrelated + bounded
  fallback cache), JSON/XML, arrays/maps/structs, Unicode collations (ICU4X),
  Avro (all 6 codecs, `avroSchema`/`avroSchemaUrl` over HTTP/HTTPS/`file:`,
  partitioned `s3://` reads, Spark-exact `to_avro` bytes), Protobuf (including
  `Any` and Google Well-Known Types), sketches (HLL, Theta, Tuple, KLL), and
  Spark-exact output column names and error classes.
- **Spark Connect 4.3.0 server** with support for ZSTD-compressed plans, reattachable execution
  (`ReattachExecute`/`ReleaseExecute`), canonical `sameSemantics` and
  cross-process deterministic `semanticHash`,
  `addArtifacts`, schema analysis, catalog commands, Python Data Source API
  (read & write), and Spark Declarative Pipelines (all 9 subcommands, including
  AUTO CDC SCD1/SCD2). [Compatibility and remaining gaps](docs/en/compatibility.md#known-differences).
- **Files, lakehouse formats & object storage**: Parquet, CSV, JSON, ORC, Avro,
  XML, text, Arrow, **Delta Lake**, **Apache Iceberg** and JDBC on local disk,
  `s3://`, `gs://`, `abfss://` and `oci://`—with zero Hadoop dependencies.
  Delta and Iceberg commits on object storage are atomic, and `k=v/` partition
  directories are auto-discovered on read.
- **Structured Streaming**: watermarks, tumbling/sliding/session windows,
  stream-stream joins (inner/outer/semi, including compositions with
  `dropDuplicates` and watermarked windowed `append` aggregations), Python
  `DataSource.streamReader` with checkpointed offsets, and crash-safe
  checkpoints on local disk and object storage (`s3://`, `gs://`, `abfss://`).
- **MLlib, GraphX & Python workers**:
  - **MLlib**: streaming partition-parallel training (`LinearRegression` via
    weighted TSQR with `weightCol`, `KMeans`, `NaiveBayes`), support for
    estimators (`LinearSVC`, `LogisticRegression`, `RandomForest`, `GBT`,
    `MLP`, `GLR`, `OneVsRest`, feature transformers) and bidirectional Spark
    4.3.0 Parquet model persistence verified live across **13 models**.
  - **GraphX**: distributed BSP/Pregel execution over in-process and
    multi-host TCP transports (`TcpBspCluster::bind_hosts` / scheduler worker
    placement) with sender-side combiners, peer failure timeouts, and
    superstep checkpointing verified across independent Docker containers.
  - **Python UDFs & RDD**: scalar, Arrow and pandas UDFs, `mapInPandas`
    planned through `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` →
    `PythonMapPartitionsExec` (with HMAC-SHA256 Ballista codecs and global
    partition slicing, verified with live multi-host `SIGKILL` worker
    failover), `applyInPandas`, UDTFs and `python/spark_rust_rdd.py` (with
    distributed `cartesian`, 1-file-per-partition `saveAsTextFile` across
    local/object storage and all 7 codecs, and configurable
    `SPARK_RUST_PYSPARK_HASH_PROFILE`).
- **Cluster & high availability**: master + workers (Apache Ballista), Arrow
  Flight shuffle, active leader failover, staged write retries with a
  two-phase lease-fenced `WriteCommitLedger` (exclusive leases with
  conditional renewal, stale-writer fencing, crash-window orphan recovery and
  concurrent retry coordination), and ready-to-use Docker Compose and
  Kubernetes manifests—no YARN, Hadoop or ZooKeeper.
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

| Query | Spark 4.3.0 | spark-rust `v1.0.0` | DuckDB 2.0.1 | vs. Spark | vs. DuckDB |
|---|---:|---:|---:|---:|---:|
| aggregate, 10M rows | 158 ms | **28 ms** | 32 ms | **5.7×** | **1.2×** |
| `GROUP BY` 1,000 keys, 10M rows | 220 ms | **42 ms** | 121 ms | **5.3×** | **2.9×** |
| `GROUP BY` 1M keys, 10M rows | 1,290 ms | **209 ms** | 587 ms | **6.2×** | **2.8×** |
| join 5M × 1.7M | 1,078 ms | **67 ms** | 232 ms | **16.1×** | **3.5×** |
| sort 10M, `LIMIT 5` | 284 ms | **35 ms** | 146 ms | **8.2×** | **4.2×** |
| string `concat` + `LIKE`, 5M rows | 308 ms | **86 ms** | 304 ms | **3.6×** | **3.6×** |
| Parquet filter + `GROUP BY` 1k keys, 5M rows | 298 ms | **36 ms** | 40 ms | **8.2×** | **1.1×** |
| Parquet join 5M × 100k + aggregate | 253 ms | **49 ms** | 65 ms | **5.2×** | **1.3×** |
| Parquet sort 5M, `LIMIT 10` | 242 ms | **12 ms** | 33 ms | **20.6×** | **2.8×** |
| Parquet write 5M rows (Snappy) | 544 ms | **115 ms** | 340 ms | **4.7×** | **3.0×** |
| **Peak RSS (`VmHWM`, full suite)** | 2,398 MB | **276 MB** | 462 MB | **8.7× less** | **1.7× less** |

- Fastest on **14 of 14 queries** overall against **both** Apache Spark 4.3.0
  (1.3× to 20.6×) and DuckDB 2.0.1 (**10 of 10** over `range()` and **4 of 4**
  over Parquet, 1.1× to 4.2×), even including the full Spark Connect gRPC+Arrow
  client-server round trip.
- **8.7× lower peak memory** than Apache Spark 4.3.0 and **1.7× lower** than
  DuckDB 2.0.1.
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
  locales/collations and 14 expressions match Spark 4.3.0, with one known
  ICU4J vs. ICU4X edge case (`UNICODE_AI COUNT(DISTINCT)` 28 in Spark vs. 27
  in ICU4X due to ICU4J's internal key/compare mismatch on `"ss"` vs. `"ß"`)
  and possible minor ICU table differences outside the audited matrix
  ([details](docs/en/compatibility.md)).
