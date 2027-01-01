[Português](README.pt-BR.md) | **English**

# spark-rust `v1.0.1`

[![Release](https://img.shields.io/github/v/release/ailake-io/spark-rust)](https://github.com/ailake-io/spark-rust/releases/tag/v1.0.1)
[![CI (Linux)](https://github.com/ailake-io/spark-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ailake-io/spark-rust/actions/workflows/ci.yml)
[![Platform](https://img.shields.io/badge/platform-Linux%20x86__64%20%7C%20aarch64-blue)](#quick-start-linux-x86_64--aarch64)
[![License](https://img.shields.io/badge/license-Apache--2.0-green)](#license)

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

## What's new in `v1.0.1`

See the full release history in [CHANGELOG.md](CHANGELOG.md).

- **Fused Big Data execution operators**: new `SparkFusedInt32PairAggExec` (multi-key `Int32` filter + partial aggregation in an L2 direct table) and `SparkFusedStarJoinAggExec` (1-way/2-way `CollectLeft` inner star-schema join + partial aggregation with dense `OnceCell` LUTs and dictionary-encoded build group columns in L1 accumulators) — **18/18 wins vs. Spark 4.3.0** and **4/4 wins vs. DuckDB 2.0.1 on the 100M-row Big Data Parquet suite** (`~2.2 GB` on disk, 3 GB RAM cap).
- **Spark 4.3.0 parity fixes**: native Spark-exact CSV & JSON file writers (`spark_text_write`: session time-zone timestamps, NTZ, Base64 JSON binary, `[01 02 FF]` CSV binary, whitespace trimming, `""` emptyValue, and all 10 CSV + JSON write options); Arrow `@udf` return-type coercion (matching PySpark 4.3); `parse_json` duplicate-key `SparkException`; non-nullable `LATERAL variant_explode` output; `FROM VALUES (...) t(cols) PIVOT/UNPIVOT`; full `from_xml`/`to_xml` options; `DATETIME_WEEK_BASED_PATTERN` (`IllegalArgumentException`) and `format_string`/`printf` error parity; join column alias scoping fix.
- **Faster builds & ~3× smaller packages**: unified multicall `spark-rust-bin` binary (symlinks for `spark-rust-master`, `spark-rust-worker`, `spark-rust-connect`), `mold` linker + `codegen-units = 16` + `strip = "symbols"` in release builds, and **0 compiler warnings** across the entire workspace.

## Highlights in `v1.0.x`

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

## Benchmarks (`v1.0.1` — including 100M-row Big Data)

Measured sequentially with **equal resources** (**4 CPU cores** via
`taskset -c 0-3`, **3 GB RAM** via cgroup `MemoryMax=3G`, Intel Core i7-6820HQ),
median of 5 runs after 1 warm-up (3 runs for the 100M-row Big Data Parquet
suite, 32 Snappy files / ~2.2 GB on disk). All **18 queries produced identical
results** across all three engines. `spark-rust` times include the full **Spark
Connect gRPC + Arrow** client-server round trip, while Spark and DuckDB ran
in-process:

| Query | Spark 4.3.0 | spark-rust `v1.0.1` | DuckDB 2.0.1 | vs. Spark | vs. DuckDB |
|---|---:|---:|---:|---:|---:|
| aggregate, 10M rows | 177.1 ms | **25.5 ms** | 30.1 ms | **6.9×** | **1.2×** |
| `GROUP BY` 1,000 keys, 10M rows | 242.8 ms | **39.8 ms** | 110.8 ms | **6.1×** | **2.8×** |
| `GROUP BY` 1M keys, 10M rows | 1,234.5 ms | **198.4 ms** | 561.9 ms | **6.2×** | **2.8×** |
| join 5M × 1.7M | 967.1 ms | **63.7 ms** | 213.4 ms | **15.2×** | **3.4×** |
| `count(DISTINCT)`, 10M rows | 286.8 ms | **64.1 ms** | 201.4 ms | **4.5×** | **3.1×** |
| sort 10M, `LIMIT 5` | 315.8 ms | **33.7 ms** | 109.8 ms | **9.4×** | **3.3×** |
| `row_number()` window, 2M rows | 279.3 ms | **140.5 ms** | 182.9 ms | **2.0×** | **1.3×** |
| string `concat` + `LIKE`, 5M rows | 287.2 ms | **81.3 ms** | 254.0 ms | **3.5×** | **3.1×** |
| CTE + filter, 20M rows | 64.6 ms | **40.5 ms** | 114.0 ms | **1.6×** | **2.8×** |
| aggregate, 50M rows | 126.1 ms | **78.9 ms** | 122.7 ms | **1.6×** | **1.6×** |
| Parquet filter + `GROUP BY` 1k keys, 5M rows | 279.9 ms | 34.8 ms | **33.3 ms** | **8.0×** | 0.96× |
| Parquet join 5M × 100k + aggregate | 258.6 ms | **36.9 ms** | 59.5 ms | **7.0×** | **1.6×** |
| Parquet sort 5M, `LIMIT 10` | 244.2 ms | **11.7 ms** | 30.1 ms | **20.8×** | **2.6×** |
| Parquet write 5M rows (Snappy) | 556.7 ms | **111.5 ms** | 312.5 ms | **5.0×** | **2.8×** |
| **BigData 100M** Parquet filter + `GROUP BY` 5k keys | 1,882.3 ms | **469.8 ms** | 636.6 ms | **4.0×** | **1.4×** |
| **BigData 100M** Parquet 3-way star join + agg | 5,233.1 ms | **562.1 ms** | 913.8 ms | **9.3×** | **1.6×** |
| **BigData 100M** Parquet filter + Top-20 sort | 3,106.7 ms | **166.1 ms** | 917.9 ms | **18.7×** | **5.5×** |
| **BigData 100M** ETL scan → 50M Parquet write | 9,241.7 ms | **2,198.4 ms** | 2,290.3 ms | **4.2×** | **1.04×** |
| **Peak RSS (`VmHWM`, full 18-query suite)** | 2,661.2 MB | **457.4 MB** | 400.8 MB | **5.8× less** | 0.88× |

- Fastest on **18 of 18 queries** against Apache Spark 4.3.0 (**1.59×** to
  **20.82×**) and **17 of 18 queries** against DuckDB 2.0.1 (**10 of 10** over
  `range()`, **3 of 4** over 5M Parquet — within 1.5 ms including Connect gRPC
  on `p01` — and **4 of 4** on the **100M-row Big Data Parquet** suite, up to
  **5.53×** faster).
- **5.8× lower peak memory** than Apache Spark 4.3.0 (`457.4 MB` vs.
  `2,661.2 MB`) while streaming 100M-row Parquet datasets inside the 3 GB cgroup
  limit.
- Full methodology, reproducible script ([`tools/bench/run_benchmark.py`](tools/bench/run_benchmark.py) / [`tools/bench/run.sh`](tools/bench/run.sh), run with `BIGDATA=1 BIGDATA_ROWS=100000000`), validation matrix (**655/655** Rust tests across 91 suites + live MinIO, Ballista and Spark 4.3.0 differential suites) and caveats:
  [compatibility and benchmarks](docs/en/compatibility.md).

## Quick start (Linux `x86_64` / `aarch64`)

### 1. Install the server

**Option 1 — Apache Spark–style distribution (`curl | bash` or tarball):**

```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/main/deploy/install.sh | bash
```

Downloads the verified [v1.0.1 release](https://github.com/ailake-io/spark-rust/releases/tag/v1.0.1)
(SHA-256 checked), installs into `~/.local/share/spark-rust` (`bin/`, `sbin/`,
`conf/`, `kubernetes/`, `docker/`, `python/spark_rust_rdd.py`) and symlinks
`spark-rust`, `spark-rust-master`, `spark-rust-worker` and `spark-rust-connect`
into `~/.local/bin` (make sure `~/.local/bin` is on your `PATH`). To uninstall,
run `deploy/install.sh --uninstall`.

**Option 2 — Python package (`pip install`, like `pip install pyspark`):**

```bash
pip install "pyspark[connect]>=4.0.0,<4.4.0" pyarrow pandas cloudpickle
pip install "https://github.com/ailake-io/spark-rust/releases/download/v1.0.1/spark_rust-1.0.1-py3-none-manylinux_2_39_$(uname -m).whl"
```

*(From a local checkout, you can also build the wheel via `deploy/build-wheel.sh`.)*

**Option 3 — Multi-arch Docker image (`linux/amd64` + `linux/arm64`, GHCR):**

```bash
docker pull ghcr.io/ailake-io/spark-rust:1.0.1
docker run --rm -p 15002:15002 -e SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
  ghcr.io/ailake-io/spark-rust:1.0.1 connect
```

**Option 4 — Build from source** (Rust stable + C toolchain, no JDK):

```bash
git clone https://github.com/ailake-io/spark-rust.git
cd spark-rust
cargo build --release -p spark-rust     # or: deploy/install.sh --from-source
```

> **Linux compatibility note:** Prebuilt tarballs and PEP 600 wheels
> (`manylinux_2_39_<arch>`) target Linux distributions with `glibc >= 2.39`
> (Ubuntu 24.04+, Debian 13+, Fedora 40+). On older Linux distributions, use
> the Docker image or `deploy/install.sh --from-source`.

### 2. Install a Spark Connect 4.x client

Any Spark Connect 4.x client works (PySpark, `pyspark-client`, Scala/Java):

```bash
pip install "pyspark[connect]>=4.0.0,<4.4.0" pyarrow pandas cloudpickle
```

Always finish Python scripts with `spark.stop()` to avoid gRPC shutdown hangs
on newer Python/grpcio versions.

### 3. Run in all 3 Spark deployment modes

1. **Single-node (`local`)** — single process, zero cluster setup:
   ```bash
   spark-rust start-connect-server               # Spark Connect on 127.0.0.1:15002
   spark-rust stop-connect-server
   ```
   ```python
   # With the spark-rust Python package (auto-starts local Connect + RDD support):
   import spark_rust
   spark = spark_rust.connect(mode="local", rdd=True)
   spark.sql("SELECT 40 + 2 AS answer").show()
   spark.stop()
   ```

2. **Standalone distributed cluster (`master` + `worker`s)** — 1 or many machines:
   ```bash
   # All-in-one local cluster (master :7077, Web UI :8080, worker, Connect :15002):
   spark-rust start-all
   spark-rust status
   spark-rust stop-all

   # Multi-machine cluster:
   # Node 1 (master):
   SPARK_RUST_MASTER_ADVERTISE_HOST=10.0.0.1 spark-rust start-master --host 0.0.0.0
   # Nodes 2..N (workers):
   spark-rust start-worker 10.0.0.1:7077 --bind 0.0.0.0
   # Connect gateway:
   SPARK_RUST_MASTER=sr://10.0.0.1:7077 SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
     spark-rust start-connect-server
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="standalone", workers=2)   # managed local cluster
   # or connect to a remote cluster:
   # spark = spark_rust.connect("sc://10.0.0.3:15002/;use_ssl=true;token=...")
   ```

3. **Kubernetes (`k8s`)** — native Deployment + worker StatefulSet (or Docker Compose):
   ```bash
   spark-rust k8s deploy --workers 4 --image ghcr.io/ailake-io/spark-rust:1.0.1
   spark-rust k8s scale 6
   spark-rust k8s status
   spark-rust k8s port-forward                   # Connect :15002 + Web UI :8080
   spark-rust k8s delete
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="k8s", namespace="default")
   ```
   *(Docker Compose alternative with master + 2 workers + Connect + S3 SeaweedFS — no local build required:
   `SPARK_RUST_TOKEN=$(openssl rand -hex 24) docker compose -f deploy/docker/compose.yaml up`.)*

### 4. Common tasks (Storage, Lakehouse, AI-Lake, UDFs & Security)

- **Object storage (`s3://`, `gs://`, `abfss://`, `oci://`)**: set standard
  environment variables on every node — no Hadoop JARs needed:
  ```bash
  export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=us-east-1
  # Optional for MinIO / SeaweedFS / S3-compatible endpoints:
  export AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
  # GCS / Azure: GOOGLE_SERVICE_ACCOUNT=/path/key.json or AZURE_STORAGE_ACCOUNT_NAME + AZURE_STORAGE_ACCOUNT_KEY
  ```
- **Delta Lake, Iceberg & AI-Lake vector search**:
  ```python
  df.write.format("delta").mode("overwrite").save("s3://bucket/orders_delta")
  spark.read.format("iceberg").load("s3://bucket/orders_iceberg").show()

  # AI-Lake vector Parquet + HNSW/IVF-PQ index:
  docs_df.write.format("ailake").option("embeddingColumn", "vec").option("metric", "cosine").save("/data/docs.ailake")
  spark.sql("SELECT id, _score FROM ailake_search('/data/docs.ailake', array(0.1, 0.2, 0.3), 5)").show()
  ```
- **Python UDFs, `mapInPandas` & RDD**: point the server (and workers) to a
  Python environment containing `pyarrow`, `pandas`, `cloudpickle` and `py4j`:
  ```bash
  export SPARK_RUST_PYTHON_EXECUTABLE=/path/to/venv/bin/python
  export SPARK_HOME=/path/to/spark-4.3.0        # optional when pyspark is installed in the venv
  ```
- **Authentication & TLS**:
  - `SPARK_RUST_TOKEN` — bearer token protecting Connect (`:15002`) and Web UI/API (`:8080`).
  - `SPARK_RUST_TLS_CERT` / `SPARK_RUST_TLS_KEY` — enable TLS on Connect (`sc://host:15002/;use_ssl=true;token=...`).
  - `SPARK_RUST_CLUSTER_SECRET` — HMAC signing key for distributed `mapInPandas` on multi-node clusters.
  - Full list of environment variables and HA/TLS setup: [deployment guide](docs/en/deployment.md).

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
| [Changelog](CHANGELOG.md) | release history and detailed changes per version |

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
  locales/collations, `UNICODE_AI COUNT(DISTINCT)` (`28/28`), and all 14
  expressions match Spark 4.3.0, with possible minor ICU data version nuances
  outside the audited matrix ([details](docs/en/compatibility.md)).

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

## License

Licensed under the **Apache License, Version 2.0**.
