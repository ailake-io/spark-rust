[Português](../pt/compatibilidade.md) | **English**

# Compatibility with Apache Spark 4.3.0 and benchmarks

Apache Spark 4.3.0 is the fixed parity target: same results, column names,
types and Spark Connect protocol. That is the goal, not a claim of complete
parity. The function-by-function audit log is in
[spark-4.3-compatibility.md](../spark-4.3-compatibility.md)
and the inventories in [`compat/spark-4.3.0`](../../compat/spark-4.3.0/SOURCES.md).

## Side-by-side check

The 24 queries below are SQL/Connect smoke checks. They do not certify all 573
SQL built-ins, 568 PySpark functions, or the full DataFrame, RDD, MLlib and
GraphX APIs. The inventories distinguish tested subsets, partial support,
missing evidence and external runtimes.

The same 24 queries (arithmetic, nulls, strings, dates, math, aggregates,
`GROUP BY` ordinals, `HAVING`, joins, windows, CTEs, `CASE`, arrays, structs,
`LATERAL VIEW explode`, casts, decimals, `DISTINCT`, sorting, `UNION`, JSON,
hashes, `typeof`) were run on Spark 4.3.0 and on spark-rust through PySpark
Connect:

| | Result |
|---|---|
| Same values | 24 / 24 (`stddev` differs in the 16th significant digit, floating-point summation order) |
| Same column names | 24 / 24 (including duplicate names such as `SELECT typeof(1), typeof(1L)`) |

The bugs this check found were fixed and covered by tests: integer division
returned through Connect as `INT`, `range()` inside `UNION`, field access on
function results (`struct(1, 2).col1`, `from_json(..).x`), `round(2.5)`
returning `3.0` instead of the decimal `3`, `where("a = 2")` and `F.expr(..)`
outside `select`, and several output names.

## Benchmark with equal resources

Each engine ran under the same limits: **4 CPU cores** (`taskset -c 0-3`) and
**3 GB of memory** (cgroup `MemoryMax=3G`), on an Intel Core i7-6820HQ.
Spark 4.3.0 in `local[4]` with `--driver-memory 2g` and
`spark.sql.shuffle.partitions=4`; DuckDB 2.0.1 (Cyanoptera) with `threads=4`,
`memory_limit=3GB`; spark-rust release build in local mode (4 partitions,
following the CPU limit), queried by PySpark over Spark Connect. Each value is the median of 5 runs after one warm-up (3 runs for the 100M-row Big Data Parquet workload); results were identical in all three engines (18/18).

### Queries over `range()`

| Query | Spark 4.3.0 (ms) | spark-rust `v1.0.1` (ms) | DuckDB 2.0.1 (ms) |
|---|---:|---:|---:|
| aggregate, 10M rows | 177.1 | **25.5** | 30.1 |
| `GROUP BY` 1,000 keys, 10M rows | 242.8 | **39.8** | 110.8 |
| `GROUP BY` 1M keys, 10M rows | 1,234.5 | **198.4** | 561.9 |
| join 5M × 1.7M | 967.1 | **63.7** | 213.4 |
| `count(DISTINCT)`, 10M rows | 286.8 | **64.1** | 201.4 |
| sort 10M, `LIMIT 5` | 315.8 | **33.7** | 109.8 |
| `row_number()` window, 2M rows | 279.3 | **140.5** | 182.9 |
| string `concat` + `LIKE`, 5M rows | 287.2 | **81.3** | 254.0 |
| CTE + filter, 20M rows | 64.6 | **40.5** | 114.0 |
| aggregate, 50M rows | 126.1 | **78.9** | 122.7 |

### Queries over Parquet files (5M rows, Snappy)

Pre-generated Parquet files on disk (four 1.25M-row `fact` files + one 100k-row `dim` file), under the same 4-core and 3 GB limits:

| Scenario | Spark 4.3.0 | spark-rust `v1.0.1` | DuckDB 2.0.1 |
|---|---:|---:|---:|
| Parquet filter + `GROUP BY` 1,000 keys, 5M rows | 279.9 ms | 34.8 ms | **33.3 ms** |
| Parquet join 5M × 100k + aggregate | 258.6 ms | **36.9 ms** | 59.5 ms |
| Parquet sort 5M, `LIMIT 10` | 244.2 ms | **11.7 ms** | 30.1 ms |
| Parquet write 5M rows (Snappy) | 556.7 ms | **111.5 ms** | 312.5 ms |

### Big Data Parquet workload (100M rows, 32 files, ~2.2 GB on disk) and peak memory

Multi-file Snappy Parquet star-schema dataset (`fact_100m`: 32 files × 3.125M rows; `dim_store`: 1,000 rows; `dim_cat`: 50 rows), streaming within the same **4 cores / 3 GB RAM** cgroup limit:

| Scenario | Spark 4.3.0 | spark-rust `v1.0.1` | DuckDB 2.0.1 |
|---|---:|---:|---:|
| BigData 100M Parquet filter + `GROUP BY` 5k keys | 1,882.3 ms | **469.8 ms** | 636.6 ms |
| BigData 100M Parquet 3-way star join + agg | 5,233.1 ms | **562.1 ms** | 913.8 ms |
| BigData 100M Parquet filter + Top-20 sort | 3,106.7 ms | **166.1 ms** | 917.9 ms |
| BigData 100M ETL scan → 50M Parquet write | 9,241.7 ms | **2,198.4 ms** | 2,290.3 ms |
| Peak RSS (`VmHWM`, full 18-query suite) | 2,661.2 MB | **457.4 MB** | 400.8 MB |

How to read it:

- spark-rust (`--release` with Thin LTO, release `v1.0.1`, including `SparkFusedInt32PairAggExec` and `SparkFusedStarJoinAggExec`) was fastest on **18 of 18 queries** against Apache Spark 4.3.0 (**1.59×** up to **20.82×** on Parquet Top-N and **18.71×** on 100M Big Data Top-20) and **17 of 18 queries** against DuckDB 2.0.1 (**10 of 10** over `range()`, **3 of 4** over 5M Parquet — within 1.5 ms including Spark Connect gRPC on `p01` — and **4 of 4** on the **100M-row Big Data Parquet** workload, up to **5.53×** faster), while using **5.8× less peak RAM** than Spark (`457.4 MB` vs. `2,661.2 MB`).
- Reproducible benchmark script and exact SQL for all 18 queries: [`tools/bench/run_benchmark.py`](../../tools/bench/run_benchmark.py) and [`tools/bench/run.sh`](../../tools/bench/run.sh) (`BIGDATA=1 BIGDATA_ROWS=100000000 tools/bench/run.sh`; note: `q01` runs first and includes `avg(id)`, whereas `q10` runs later with warm JVM JIT and omits `avg(id)`, and `q09` filters to 1/7 of rows before aggregating). See [CHANGELOG.md](../../CHANGELOG.md) for the complete `v1.0.1` change list.
- Spark Connect adds a round trip and Arrow transfer to spark-rust's numbers;
  Spark and DuckDB ran in-process.
- This is one laptop and generated data: use it for orders of magnitude, not
  as a formal benchmark.

## Avro and Protobuf functions

`from_avro`, `to_avro`, `schema_of_avro`, `from_protobuf` and `to_protobuf`
are built in (Spark needs the spark-avro / spark-protobuf packages) and were
checked against Spark 4.3.0 with those packages: same bytes, types and error
messages. Protobuf message types come from a descriptor set file or binary
(`protoc --include_imports --descriptor_set_out=...`); Java message classes
are not available. `to_avro` without an explicit schema preserves nullable-column encoding and matches Spark 4.3.0 byte-for-byte on non-null literals and constant expressions (`1`, `'x'`, `named_struct`, `array`, `map` — 6/6 verified live against Spark 4.3.0). File readers and writers accept `avroSchema` and `avroSchemaUrl` (local path, `file:`, `http://`, and `https://`, supporting custom root CAs via `SPARK_RUST_AVRO_SCHEMA_CA_CERT` or `SSL_CERT_FILE`). All 6 compression codecs (`uncompressed`, `deflate`, `snappy`, `zstandard`, `xz`, `bzip2`), `positionalFieldMatching`, `recordName`/`recordNamespace`, `file://`, `http://`, and real TLS `https://` `avroSchemaUrl` (including `INT` to `BIGINT` promotion and reader defaults), plus partitioned read/write (`day=2026`, `basePath`) on local disk and real MinIO (`s3://`) were verified live against Spark 4.3.0.
Protobuf `Any` automatically registers all Google Well-Known Types (`Timestamp`, `Duration`, `Any`, `Empty`, and all 9 primitive wrapper types) in `Descriptors::load` even when absent from the user-supplied descriptor set; unknown `Any` type URLs fail with Spark's `MALFORMED_PROTOBUF_MESSAGE`, matching Spark 4.3.0.
Recursive Protobuf messages fail with `RECURSIVE_PROTOBUF_SCHEMA`, as in
Spark's default. Descriptor files must be regular files of at most 16 MiB;
descriptors whose references do not resolve are rejected, and a message
may expand to at most 100,000 fields.

## Unicode collations

The engine uses ICU4X for Unicode sort keys and locale tailoring. On the full `p127` live differential probe against Apache Spark 4.3.0 (20 collations × 42 words + 14 expressions covering `UNICODE`, `UNICODE_CI`, `UNICODE_AI`, `UNICODE_CI_AI`, `UTF8_LCASE`, `de`, `de_CI`, `sv`, `sv_CI_AI`, `tr`, `tr_CI`, `es`, `da`, `fr_CI`, `en_US`, `sr_Cyrl`, `zh`, `ja_CI`, `lt`, `is`), **all 20 sort orders, `UNICODE_AI COUNT(DISTINCT)` (`28/28`), and all 14 expressions** (`ﬁ = fi`, `ß != ss` under `de_CI` and `UNICODE_AI`, Turkish `tr_CI`, `contains`, `replace`, `startswith`, `instr`, `en_USA`, and `locate` type error) match Spark 4.3.0 100%. Because Spark uses ICU4J and spark-rust uses ICU4X, minor ICU data version nuances may remain outside the audited matrix.

## Known differences

- **Spark Connect 4.3.0** covers compressed plans, reattachment, schema and file analysis, catalog operations, the Python Data Source API (batch and streaming via `DataSource.streamReader`/`simpleStreamReader` with `initialOffset`/`latestOffset`/`partitions`/`read`/`commit(end)` and checkpoint resume), and all nine Pipeline subcommands. The `sameSemantics` matrix passed 5/5 and canonicalizes `Drop`/`WithColumnsRenamed`/`Repartition`/`Sample` with a normalized DataFusion logical-plan fallback; `semanticHash` uses SHA-256 for a cross-process stable value on deterministic plans (Catalyst's internal JVM `hashCode` integer is not a public contract). `ExecuteExternalCommand` uses the [JVM plugin](legacy-jvm.md).
- **Structured Streaming** supports watermarks, tumbling/sliding/session windows, stream-stream joins (inner/outer/semi) including compositions with `dropDuplicates` and watermarked windowed `append`-mode aggregations (retaining Spark's `[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION]` rejection for non-watermarked `append` aggregations), Python `DataSource.streamReader` with checkpointed offsets and crash-safe replay of pending `commit(end)` on restart (verified live with zero loss or duplication), and local/object-storage checkpoints. `Continuous` and `RealTime` triggers run on the micro-batch loop (Spark 4.3.0's own Real-Time Mode is limited to Kafka).
- **Write failover** uses the two-phase lease-fenced `WriteCommitLedger` protocol (`commitId` / `spark.rust.write.commitId`): an exclusive generation-stamped lease lock (`O_CREAT|O_EXCL` locally, `PutMode::Create` on object stores), automatic lease heartbeat kept alive across staging, backup, promotion, `<commit_id>.json`, and `_SUCCESS` (`promote_and_commit_with_heartbeat`), phased `.pending.json` manifests (`BackingUp` vs. `Promoting`, preventing a crash during backup from deleting an un-backed-up old file with a colliding name), non-overwriting file promotion (`hard_link`/`create_new` locally and `rename_relative_if_not_exists` with `If-None-Match: *` fallback on S3/MinIO), `<commit_id>.json` recording both committed `files` and `success_files` (enabling idempotent `_SUCCESS` recovery and race-free fenced cleanup via `cleanup_fenced_promoted_after_commit`, which issues zero target `DELETE`s while another writer is active and only removes stray paths strictly disjoint from the winner's committed `files` — eliminating the check-then-delete race even on S3/MinIO without `If-Match` `DELETE`), and reversible backup+restore `SaveMode::Overwrite` that preserves the backup on restore failure in both ledger and non-ledger remote writes (`object_store_swap_overwrite`); local non-ledger `Overwrite` uses staged backup + automatic rollback (`swap_local_overwrite_dir`, already safer than Apache Spark's non-atomic `fs.delete` overwrite), and supplying `commitId` provides full crash-safe recovery (verified across **20/20** `write_commit_ledger_tests`, Connect `write_overwrite_safety_tests`, and live MinIO `s3://` concurrent replacement).
- **Python in clusters**: `RelType::MapPartitions` (`mapInPandas`/`mapInArrow`) lowers directly to `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` → `PythonMapPartitionsExec` in DataFusion/Ballista plans, with HMAC-SHA256-authenticated `LogicalNodeCodec`, `PhysicalNodeCodec`, and `PartitionSlicer` (preserving global `SPARK_RUST_PARTITION_ID` across workers) registered on `connect`, `master`, and `worker`, plus logical codecs for `SortWithinPartitions`, `KeptSort`, `SparkLocalScan`, and multi-partition `MemTable`. Verified on a multi-host Docker cluster (4 independent containers on an isolated bridge network: `sr-master`, `sr-worker-1`, `sr-worker-2`, `sr-connect`), running `mapInPandas` across both workers (`pids=0..7`), multi-host `cartesian` with exact accumulators, and live `docker kill -s SIGKILL sr-worker-2` mid-flight with automatic rescheduling and exact recovery (`40/40` rows, `210/210` accumulators), and re-verified at commit `4be1e08` with all post-`a865a10` plans (`p01` Parquet filter + `GROUP BY`, 40k-key `GROUP BY`, Snappy Parquet write, `cartesian`, and `saveAsTextFile`).
- **MLlib** streams partitions in parallel for `LinearRegression` (including `weightCol`, verified to `3.91e-14` across all 8 `fitIntercept`/`standardization`/`regParam` combos against Spark 4.3.0), `KMeans`, and `NaiveBayes`; secondary estimators still collect partitions on the driver. Bidirectional Spark 4.3.0 ↔ `spark-rust` Parquet persistence was verified live for **13/13 models** (`LinearRegression`, `LogisticRegression`, `LinearSVC`, `KMeans`, `NaiveBayes`, `StandardScaler`, `MaxAbsScaler`, `MinMaxScaler`, `PCA`, `StringIndexer`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GeneralizedLinearRegression`).
- **GraphX** provides distributed BSP/Pregel over TCP with multi-host binding (`TcpBspCluster::bind_hosts`), peer accept/read timeouts for dead-worker detection, scheduler worker placement (`TcpBspCluster::from_scheduler_workers` / `plan_cluster_placement`), and fault-tolerant superstep checkpointing with worker crash recovery (`distributed_pregel_fault_tolerant`, **5/5** unit tests + live multi-host verification across **3 independent Docker containers** with a superstep-2 crash, checkpoint rollback, and exact `12/12` vertex convergence).
- **SQL and formats**: multi-value `IN`/`NOT IN` subqueries (`F.struct("a","b").isin(s2.select("x","y"))`) preserve exact SQL 3VL NULL handling and raise `[DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH]` on arity mismatch; `LateralJoin` supports nested subqueries (`Scalar`, `In`, `Exists`) and the `LATERAL` fallback uses `SPARK_RUST_LATERAL_MAX_BINDINGS` (default 10,000) as a bounded memoization cache (evicting on saturation rather than failing past 10k distinct outer values; verified live with 15 distinct outer values and `MAX_BINDINGS=3`). `to_avro` without schema matches Spark 4.3.0 byte-for-byte on literals (6/6), and partitioned Avro read/write on real MinIO S3 with HTTPS `avroSchemaUrl` was verified live against Spark 4.3.0. **AI-Lake (`format("ailake")`)** supports full read/write over Spark Connect (`SaveMode` `overwrite`/`append`/`error`/`ignore`), single files and multi-file directories on both local FS and object storage (`s3://`, `gs://`, `abfss://`, `oci://`), storage/index options (`embeddingColumn`, `metric`, `precision` `f32`/`f16`/`i8`, `preNormalize`, `hnswM`, `hnswEfConstruction`, `keepRawForReranking`, `indexType`, `includeEmbeddings`), and multi-file kNN search via DataFrame `queryVector`/`k`/`ef` options or the SQL table-valued function `ailake_search(path, query_vector [, k [, ef [, column [, include_embeddings]]]])` (verified in **5/5** `native_sql_ailake_compat` + **5/5** live PySpark Connect & MinIO `s3://` checks). The parallel Parquet writer uses `tokio::task::JoinSet` to abort and await every sibling partition task before returning an error (`5/5` `spark_parquet_write`). `UNICODE_AI` `COUNT(DISTINCT)` now matches Spark 4.3.0 (`28/28`).
- **RDD**: in the Python adapter (`python/spark_rust_rdd.py`), `cartesian` runs fully distributed in bounded 2048-row chunks (no driver `.collect()`, no `crossJoin` fallback), spills skewed/large partition inputs to disk via `SpooledTemporaryFile` (`SPARK_RUST_CARTESIAN_SPILL_BYTES`, default `4 MiB`), and reuses a single unknown-partition discovery cache across repeated actions with explicit cleanup in `unpersist()` and `weakref.finalize`, preserving `P_l * P_r` partitions, per-left-item right re-evaluation, and empty-left short-circuiting; `saveAsTextFile` uses streaming per-partition `write_text_rdd_with_options` on both local FS and remote object storage (`RemoteTextPartUploader` using 5 MiB `put_multipart` streaming chunks across all 7 codecs — `uncompressed`, `gzip`, `bzip2`, `deflate`, `snappy`, `lz4` via 256 KiB `HadoopBlockWriter`, and `zstd` — plus a remote staging prefix, async `Drop` guards for abrupt cancellation, and full rollback of all written keys on any late error), emitting exact 1-file-per-partition layouts (`part-00000..part-(N-1)` including empty partitions, `emptyRDD`, and `NativeSession::read_batches` coalescing explicit partitions under volume) and pre-evaluation `PATH_ALREADY_EXISTS` guards — verified via `test_spark_rust_rdd_cartesian_accumulators.py`, `test_spark_rust_rdd_save_text_accumulators.py`, `test_spark_rust_rdd_lineage.py`, forced-spill skewed `cartesian`, repeated actions + `unpersist()`, and **live MinIO `s3://`** (late failure with zero debris, > 5 MiB plain/gzip multipart, and streaming `deflate`/`snappy`/`lz4`). In `engine-rdd`, `PySparkHashProfile::configured()` allows selecting the CPython profile process-wide via `SPARK_RUST_PYSPARK_HASH_PROFILE=auto|siphash13|siphash24` (keeping `SipHash24` default for backward compatibility with Python 3.10 fixtures), alongside `PySparkAutoPartitioner`.
- **Consolidated regression through release `v1.0.1`**: **655/655** Rust tests across 91 suites + **0 compiler warnings** workspace-wide + live **MinIO `s3://`** integration, live Python `DataSource.streamReader` crash-before-commit restart recovery, versioned Python RDD suites, forced-spill `cartesian` (`4 KiB`), `v1.0.1` differential probes (11/11 byte-exact Spark CSV & JSON writers, Arrow `@udf` return-type coercion, `parse_json` duplicate keys, non-nullable `LATERAL variant_explode`, `VALUES ... PIVOT/UNPIVOT`, XML options, `DATETIME_WEEK_BASED_PATTERN`, `format_string`), unified multicall `spark-rust-bin` packaging smoke, and the 18-query / 100M-row Big Data benchmark — 100% passing.
- **Accepted architectural differences**: `EXPLAIN` prints DataFusion plans rather than Catalyst/JVM codegen; row order without `ORDER BY` is deterministic in spark-rust; Unicode collations use ICU4X (Spark uses ICU4J).

- `SparkContext`/RDD APIs are not part of Spark Connect. `python/spark_rust_rdd.py`
  adds the common part on top of DataFrames (`import spark_rust_rdd;
  spark_rust_rdd.install()` gives `spark.sparkContext` and `df.rdd`):
  `parallelize`, `textFile`, `broadcast`, `map`/`flatMap`/`filter`/
  `mapPartitions`, `reduceByKey`/`groupByKey`/`aggregateByKey`, joins,
  `distinct`, `sortBy`, `collect`/`count`/`reduce`/`take`, `toDF` and more,
  implemented through `mapInPandas`, plus accumulators (`sc.accumulator`,
  custom `AccumulatorParam`), `partitionBy` with custom partition functions
  and a distributed range `sortBy`. The Python adapter and native Rust RDD
  engine overlap but are not certified across the full surface: the RDD
  catalog marks 102 of 106 entries as tested local subsets; four generic Hadoop
  writer APIs have tested support only through the JVM plugin, not native
  `engine-rdd`. The Rust engine
  includes `mapPartitionsWithIndex`, `zipWithIndex`, `saveAsTextFile`, and
  specific local SequenceFile/Pickle paths. The Python adapter's Hadoop formats
  (`saveAsHadoopFile`, `saveAsNewAPIHadoopFile`, `saveAsSequenceFile`,
  `saveAs*HadoopDataset`, `hadoopFile`, `newAPIHadoopFile`, `sequenceFile`,
  `*HadoopRDD`) run on the [JVM bridge](legacy-jvm.md) with Spark's Hadoop
  classes. Python adapter `zipWithIndex` queries counts on the driver; that
  is separate from the Rust RDD implementation. Results reach
  the client as plain data (built-in types, `Row`, `Decimal`, dates), never
  pickled, so a malicious server cannot run code in the client; other
  classes need `install(trust_server=True)`, which returns them pickled.
  Support beyond documented subsets needs audit, workers or
  [legacy JVM code](legacy-jvm.md), depending on the API.

## Next steps (`v1.1+`)

- **Distributed remote text scan on cluster workers**: serialize remote text
  line reading (`SparkRemoteTextExec`) through the Ballista logical/physical
  codecs so `s3://`, `gs://`, `abfss://` and `oci://` text partitions stream
  directly on workers instead of passing through the driver.
- **Distributed training for secondary MLlib estimators**: extend partition-
  streaming training beyond `LinearRegression` (with `weightCol`), `KMeans`
  and `NaiveBayes` to 1-pass scalers/transformers (`StandardScaler`,
  `MinMaxScaler`, `MaxAbsScaler`, `PCA`, `StringIndexer`, `Imputer`,
  `CountVectorizer`, `IDF`), iterative L-BFGS/IRLS estimators
  (`LogisticRegression`, `LinearSVC`, `GeneralizedLinearRegression`), and
  tree/ALS/LDA estimators.
- **Dedicated continuous/real-time streaming runtime**: add long-running
  per-partition tasks with asynchronous epoch-barrier checkpointing (and native
  Kafka support) for `Continuous` and `RealTime` Structured Streaming triggers
  beyond the current micro-batch loop.
