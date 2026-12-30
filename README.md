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
  and time zones, windows, multi-value `IN`/`NOT IN` subqueries (SQL 3VL),
  generators & `LATERAL` (decorrelated + nested subqueries + bounded fallback
  cache), JSON/XML, arrays/maps/structs, Unicode collations (ICU4X), Avro (all
  6 codecs, `avroSchema`/`avroSchemaUrl` over HTTP/HTTPS/`file:`, partitioned
  `s3://` reads, Spark-exact `to_avro` bytes), Protobuf (including `Any` and
  Google Well-Known Types), sketches (HLL, Theta, Tuple, KLL), and Spark-exact
  output column names and error classes.
- **Spark Connect 4.3.0 server** with support for ZSTD-compressed plans, reattachable execution
  (`ReattachExecute`/`ReleaseExecute`), canonical `sameSemantics` and
  cross-process deterministic `semanticHash`,
  `addArtifacts`, schema analysis, catalog commands, Python Data Source API
  (batch & streaming), and Spark Declarative Pipelines (all 9 subcommands,
  including AUTO CDC SCD1/SCD2). [Compatibility and known differences](docs/en/compatibility.md#known-differences).
- **Files, lakehouse formats & object storage**: Parquet, CSV, JSON, ORC, Avro,
  XML, text, Arrow, **Delta Lake**, **Apache Iceberg**, **AI-Lake** (vector
  Parquet + embedded HNSW/IVF-PQ index via `format("ailake")` read/write with
  `embeddingColumn`/`metric`/`precision`/`hnswM`/`hnswEfConstruction`/
  `includeEmbeddings`/`queryVector` options and the `ailake_search(...)` SQL
  kNN table function across local and object-storage multi-file directories)
  and JDBC on local disk, `s3://`, `gs://`, `abfss://` and `oci://`—with zero
  Hadoop dependencies. Delta and Iceberg commits on object storage are atomic,
  and `k=v/` partition directories are auto-discovered on read.
- **Structured Streaming**: watermarks, tumbling/sliding/session windows,
  stream-stream joins (inner/outer/semi, including compositions with
  `dropDuplicates` and watermarked windowed `append` aggregations), Python
  `DataSource.streamReader` with checkpointed offsets and crash-safe replay of
  pending `commit(end)` on restart, and crash-safe checkpoints on local disk
  and object storage (`s3://`, `gs://`, `abfss://`).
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
    distributed disk-spilling `cartesian`, streaming 1-file-per-partition
    `saveAsTextFile` across local/object storage and all 7 codecs with abrupt
    cancellation cleanup, and configurable `SPARK_RUST_PYSPARK_HASH_PROFILE`).
- **Cluster & high availability**: master + workers (Apache Ballista), Arrow
  Flight shuffle, active leader failover, staged write retries with a
  two-phase lease-fenced `WriteCommitLedger` (exclusive leases with automatic
  heartbeat across staging/backup/promotion/commit, phased
  `BackingUp`/`Promoting` overwrite recovery, safe backup preservation,
  race-free fenced cleanup verified live on MinIO `s3://`, and idempotent
  `_SUCCESS` recovery), and ready-to-use Docker Compose and Kubernetes
  manifests—no YARN, Hadoop or ZooKeeper.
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
| aggregate, 10M rows | 158.3 ms | **27.8 ms** | 32.4 ms | **5.7×** | **1.2×** |
| `GROUP BY` 1,000 keys, 10M rows | 219.7 ms | **41.9 ms** | 121.2 ms | **5.3×** | **2.9×** |
| `GROUP BY` 1M keys, 10M rows | 1,290.1 ms | **208.7 ms** | 586.9 ms | **6.2×** | **2.8×** |
| join 5M × 1.7M | 1,078.3 ms | **67.0 ms** | 231.7 ms | **16.1×** | **3.5×** |
| `count(DISTINCT)`, 10M rows | 249.5 ms | **67.2 ms** | 231.0 ms | **3.7×** | **3.4×** |
| sort 10M, `LIMIT 5` | 284.1 ms | **34.8 ms** | 146.2 ms | **8.2×** | **4.2×** |
| `row_number()` window, 2M rows | 302.6 ms | **147.3 ms** | 179.2 ms | **2.1×** | **1.2×** |
| string `concat` + `LIKE`, 5M rows | 307.5 ms | **85.5 ms** | 304.1 ms | **3.6×** | **3.6×** |
| CTE + filter, 20M rows | 72.3 ms | **45.5 ms** | 130.2 ms | **1.6×** | **2.9×** |
| aggregate, 50M rows | 114.7 ms | **89.8 ms** | 132.7 ms | **1.3×** | **1.5×** |
| Parquet filter + `GROUP BY` 1k keys, 5M rows | 297.9 ms | **36.4 ms** | 39.5 ms | **8.2×** | **1.1×** |
| Parquet join 5M × 100k + aggregate | 252.7 ms | **49.0 ms** | 64.9 ms | **5.2×** | **1.3×** |
| Parquet sort 5M, `LIMIT 10` | 242.4 ms | **11.8 ms** | 33.2 ms | **20.6×** | **2.8×** |
| Parquet write 5M rows (Snappy) | 543.8 ms | **115.1 ms** | 339.7 ms | **4.7×** | **3.0×** |
| **Peak RSS (`VmHWM`, full suite)** | 2,397.8 MB | **276.0 MB** | 462.3 MB | **8.7× less** | **1.7× less** |

- Fastest on **14 of 14 queries** overall against **both** Apache Spark 4.3.0
  (1.28× to 20.57×) and DuckDB 2.0.1 (**10 of 10** over `range()` and **4 of 4**
  over Parquet, 1.08× to 4.20×), even including the full Spark Connect
  gRPC+Arrow client-server round trip.
- **8.7× lower peak memory** than Apache Spark 4.3.0 and **1.7× lower** than
  DuckDB 2.0.1.
- Full methodology, validation matrix (**655/655** Rust tests across 91 suites
  + live MinIO, Ballista and Spark 4.3.0 differential suites) and caveats:
  [compatibility and benchmarks](docs/en/compatibility.md).

## Quick start (Linux `x86_64` / `aarch64`)

### Install

**Option 1 — Apache Spark–style distribution (`curl | bash` or tarball):**

```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/develop/deploy/install.sh | bash
```

Installs into `~/.local/share/spark-rust` (`bin/`, `sbin/`, `conf/`,
`kubernetes/`, `docker/`, `python/spark_rust_rdd.py`) and links `spark-rust`,
`spark-rust-master`, `spark-rust-worker` and `spark-rust-connect` into
`~/.local/bin`. Package offline via `deploy/package.sh` or build from source
via `deploy/install.sh --from-source`.

**Option 2 — Python package (`pip install spark-rust`, like `pip install pyspark`):**

```bash
deploy/build-wheel.sh
pip install dist/spark_rust-1.0.0-py3-none-manylinux_*_x86_64.whl
```

**Option 3 — Published multi-arch Docker image (`linux/amd64` + `linux/arm64`, GHCR):**

```bash
docker pull ghcr.io/ailake-io/spark-rust:1.0.0
docker run --rm -p 15002:15002 -e SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
  ghcr.io/ailake-io/spark-rust:1.0.0 connect
```

All three distribution artifacts (Linux tarballs, Python wheels and the multi-arch
`ghcr.io/ailake-io/spark-rust` container image) are built and published automatically
by `.github/workflows/release.yml` on `v*` tags. Prebuilt Linux tarballs and
PEP 600 wheels (`manylinux_2_39_<arch>`) target Linux distributions with
`glibc >= 2.39` (e.g., Ubuntu 24.04+, Debian 13+, Fedora 40+); on older Linux
distributions, use the Docker image or `deploy/install.sh --from-source`.

### Run in all 3 Spark deployment modes

1. **Single-node (`local`)** — single process, zero cluster setup:
   ```bash
   spark-rust start-connect-server               # Spark Connect on 127.0.0.1:15002
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="local", rdd=True)
   ```

2. **Standalone distributed cluster (`master` + `worker`s)** — one or many machines:
   ```bash
   spark-rust start-all                          # local master (:7077, UI :8080) + worker + Connect
   spark-rust status
   spark-rust stop-all
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="standalone", workers=2)   # managed local cluster
   # or connect to a multi-machine cluster:
   # spark = spark_rust.connect("sc://10.0.0.3:15002/;use_ssl=true;token=...")
   ```

3. **Kubernetes (`k8s`)** — native Deployment + worker StatefulSet (or Docker Compose):
   ```bash
   spark-rust k8s deploy --workers 4 --image ghcr.io/ailake-io/spark-rust:v1.0.0
   spark-rust k8s status
   spark-rust k8s port-forward                   # Connect :15002 + Web UI :8080
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="k8s", namespace="default")
   ```
   *(Docker Compose alternative: `deploy/docker/build.sh && SPARK_RUST_TOKEN=... docker compose -f deploy/docker/compose.yaml up`.)*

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

## Next steps (`v1.1+`)

- **Distributed remote text scan on cluster workers**: add a serializable
  DataFusion/Ballista scan node (`SparkRemoteTextExec`) so remote text files in
  line mode (`s3://`, `gs://`, `abfss://`, `oci://`) stream directly on cluster
  workers rather than passing through the driver.
- **Distributed training for secondary MLlib estimators**: extend partition-
  streaming training beyond `LinearRegression` (with `weightCol`), `KMeans`,
  and `NaiveBayes` to 1-pass feature estimators (`StandardScaler`,
  `MinMaxScaler`, `MaxAbsScaler`, `PCA`, `StringIndexer`, `Imputer`,
  `CountVectorizer`, `IDF`), iterative L-BFGS/IRLS models
  (`LogisticRegression`, `LinearSVC`, `GeneralizedLinearRegression`), and
  tree/ALS/LDA estimators.
- **Dedicated continuous/real-time streaming runtime**: implement long-running
  per-partition tasks with asynchronous epoch-barrier checkpointing (and native
  Kafka support) for `Continuous` and `RealTime` Structured Streaming triggers
  beyond the current micro-batch execution loop.
