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
`spark.sql.shuffle.partitions=4`; DuckDB 1.5.3 with `threads=4`,
`memory_limit=3GB`; spark-rust release build in local mode (4 partitions,
following the CPU limit), queried by PySpark over Spark Connect. Each value is
the median of 5 runs after one warm-up; results were identical in all three
engines.

### Queries over `range()`

| Query | Spark 4.3.0 (ms) | spark-rust (ms) | DuckDB 1.5.3 (ms) |
|---|---:|---:|---:|
| aggregate, 10M rows | 222.2 | **35.5** | 72.5 |
| `GROUP BY` 1,000 keys, 10M rows | 267.4 | **52.4** | 248.0 |
| `GROUP BY` 1M keys, 10M rows | 1,646.0 | **355.3** | 1,049.1 |
| join 5M × 1.7M | 1,204.9 | **85.9** | 251.8 |
| `count(DISTINCT)`, 10M rows | 404.7 | **98.4** | 327.5 |
| sort 10M, `LIMIT 5` | 363.8 | **49.2** | 231.6 |
| `row_number()` window, 2M rows | 434.4 | **219.2** | 227.1 |
| string `concat` + `LIKE`, 5M rows | 365.8 | **100.3** | 362.7 |
| CTE + filter, 20M rows | 93.3 | **67.9** | 311.4 |
| aggregate, 50M rows | 159.3 | **129.3** | 246.5 |

### Queries over Parquet files (5M rows, Snappy) and peak memory

Pre-generated Parquet files on disk (four 1.25M-row `fact` files + one 100k-row `dim` file), under the same 4-core and 3 GB limits:

| Scenario | Spark 4.3.0 | spark-rust | DuckDB 1.5.3 |
|---|---:|---:|---:|
| Parquet filter + `GROUP BY` 1,000 keys, 5M rows | 323.8 ms | 61.2 ms | **54.3 ms** |
| Parquet join 5M × 100k + aggregate | 374.6 ms | **62.4 ms** | 114.8 ms |
| Parquet sort 5M, `LIMIT 10` | 330.8 ms | **14.2 ms** | 53.1 ms |
| Parquet write 5M rows (Snappy) | 765.6 ms | **474.1 ms** | 706.3 ms |
| Peak RSS (`VmHWM`, full suite) | 2,490.0 MB | **282.0 MB** | 797.6 MB |

How to read it:

- spark-rust was fastest on **13 of 14 queries** (**10 of 10** over `range()` and **3 of 4** over Parquet) and beat Apache Spark 4.3.0 on **all 14 queries** (from **1.2×** up to **23.3×** on Parquet Top-N and **14.0×** on join 5M × 1.7M), while using **8.8× less RAM** than Spark (`282 MB` vs. `2,490 MB`) and **2.8× less** than DuckDB (`798 MB`).
- DuckDB edged ahead by 6.9 ms on Parquet filter + 1,000-key `GROUP BY` (54.3 ms vs. 61.2 ms, where spark-rust includes the Spark Connect round trip).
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
are not available. Differences: `to_avro` without a schema marks values built
from literals nullable (Spark: non-null), adding the `["T","null"]` branch
byte; nullable columns encode as in Spark, and an explicit schema gives
exact bytes. File readers and writers accept `avroSchema` and `avroSchemaUrl` (local path, `file:`, `http://`, and `https://`). All 6 compression codecs (`uncompressed`, `deflate`, `snappy`, `zstandard`, `xz`, `bzip2`), `positionalFieldMatching`, `recordName`/`recordNamespace`, HTTP and `file://` `avroSchemaUrl` (including `INT` to `BIGINT` promotion and reader defaults), and partitioned read/write were verified bidirectionally against live Spark 4.3.0 (8/8 pass). Connect also applies `avroSchemaUrl` and writer-schema inference on Avro files in object stores (`s3://`) with explicit `basePath` and `day=2026` partitions.
Protobuf `Any` automatically registers all Google Well-Known Types (`Timestamp`, `Duration`, `Any`, `Empty`, and all 9 primitive wrapper types) in `Descriptors::load` even when absent from the user-supplied descriptor set; unknown `Any` type URLs fail with Spark's `MALFORMED_PROTOBUF_MESSAGE`, matching Spark 4.3.0.
Recursive Protobuf messages fail with `RECURSIVE_PROTOBUF_SCHEMA`, as in
Spark's default. Descriptor files must be regular files of at most 16 MiB;
descriptors whose references do not resolve are rejected, and a message
may expand to at most 100,000 fields.

## Unicode collations

The engine uses ICU4X for Unicode sort keys and locale tailoring. On the full `p127` live differential probe against Apache Spark 4.3.0 (20 collations × 42 words + 14 expressions covering `UNICODE`, `UNICODE_CI`, `UNICODE_AI`, `UNICODE_CI_AI`, `UTF8_LCASE`, `de`, `de_CI`, `sv`, `sv_CI_AI`, `tr`, `tr_CI`, `es`, `da`, `fr_CI`, `en_US`, `sr_Cyrl`, `zh`, `ja_CI`, `lt`, `is`), **all 20 sort orders and all 14 expressions** (`ﬁ = fi`, `ß != ss` under `de_CI`, Turkish `tr_CI`, `contains`, `replace`, `startswith`, `instr`, `en_USA`, and `locate` type error) match Spark 4.3.0 100%; the single `count(distinct)` difference under `UNICODE_AI` (`28` vs `27`) stems from an internal ICU4J inconsistency (`getCollationKey("ss") == getCollationKey("ß") == [79, 79, 1, 0]` while `compare("ss", "ß") == -1`). Because Spark uses ICU4J and spark-rust uses ICU4X, minor ICU data version nuances may remain outside the audited matrix.

## Known differences

- **Spark Connect 4.3.0 protocol (100% of `CommandType` and `RelType` variants)**: ZSTD compressed plans (`ExecutePlan` and `AnalyzePlan`), reattachable executions (`ReattachExecute`/`ReleaseExecute`), `sameSemantics`/`semanticHash`, `inputFiles`, `htmlString` (`_repr_html_`), `Parse` (CSV/JSON/XML over DataFrames), catalog (`refreshByPath`, `createExternalTable`, `dropView`, ...), `RemoveCachedRemoteRelation`, `GetResources`, `PipelineCommand` (all 9 Spark Declarative Pipelines subcommands, including SQL graph elements, AUTO CDC SCD1/SCD2, dry runs and output flows), Python Data Source API (`RegisterDataSource`, `CommonInlineUserDefinedDataSource`, read/write), and `ExecuteExternalCommand` (routed through `ExternalCommandProvider` on the optional [JVM bridge](legacy-jvm.md)).
- **Scale, MLlib, GraphX & distributed execution**:
  - **MLlib**: full parameter parity across estimators (`LinearSVC fitIntercept=false`, `KMeans cosine`, `NaiveBayes bernoulli/complement/gaussian`, `MLP gd`, `GLR binomial/probit`, generic `OneVsRest`, `LinearRegression` with `standardization=true/false` and Spark 4.3.0 `WeightedLeastSquares` L2 scaling matching to `< 1e-12`), bidirectional Spark 4.3.0 Parquet model persistence verified against live Spark 4.3.0, and streaming partition-parallel training (`LinearRegression` via TSQR, `KMeans` Lloyd passes, `NaiveBayes`) without materializing `Vec<MlVector>` on the driver.
  - **GraphX**: distributed BSP/Pregel message-passing runtime (`InProcessBspTransport` and real networked `TcpBspTransport`/`TcpBspCluster`) with sender-side combiners and replica synchronization.
  - **Distributed Python workers & write failover**: `PythonMapPartitionsExec` streams each partition through a local CPython worker directly inside Ballista executors via an HMAC-SHA256-authenticated `PhysicalNodeCodec`; active-leader failover caching (`ACTIVE_LEADER_CACHE`), Avro/Parquet/CSV/JSON staged write retries, and `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`) provide idempotent writes across leader loss.
- **Accepted architectural differences**: `EXPLAIN` describes DataFusion operators rather than Catalyst/JVM codegen; row order without `ORDER BY` is deterministic in spark-rust; Unicode collations use ICU4X (Spark uses ICU4J), so covered locales/rules match Spark 4.3.0 while fine-grained ICU version differences may exist outside the audited matrix.
- `SparkContext`/RDD APIs are not part of Spark Connect. `python/spark_rust_rdd.py`
  adds the common part on top of DataFrames (`import spark_rust_rdd;
  spark_rust_rdd.install()` gives `spark.sparkContext` and `df.rdd`):
  `parallelize`, `textFile`, `broadcast`, `map`/`flatMap`/`filter`/
  `mapPartitions`, `reduceByKey`/`groupByKey`/`aggregateByKey`, joins,
  `distinct`, `sortBy`, `collect`/`count`/`reduce`/`take`, `toDF` and more,
  distributed through `mapInPandas`, plus accumulators (`sc.accumulator`,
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
