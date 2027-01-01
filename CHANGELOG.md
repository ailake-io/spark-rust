# Changelog

All notable changes to **spark-rust** are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
this project adheres to [Semantic Versioning](https://semver.org/).

---

## [1.0.1] - 2027-01-01

### Performance
- **Multi-key integer partial aggregation fusion (`SparkFusedInt32PairAggExec`)** in `crates/engine-sql/src/spark_fused_agg.rs`:
  - Fuses `Int32` scalar range/equality filters (`>=`, `>`, `<=`, `<`, `=`, `!=`) with 2-key `Int32` `Partial` `AggregateExec` (`sum`, `min`, `max`, `count`) into an L2-resident direct table (with exact hash-map overflow and `NULL`/`NaN` semantics), eliminating intermediate `FilterExec` row copies and `aHash` overhead.
  - Tightened the single-key `Int64` fused loop (`SparkFusedPartialAggExec`) by hoisting direct slice references.
  - 100M-row Parquet filter + `GROUP BY` 5k keys: **469.8 ms** (**4.01×** faster than Spark 4.3.0, **1.36×** faster than DuckDB 2.0.1).
- **Star-schema join + aggregation fusion (`SparkFusedStarJoinAggExec`)** in `crates/engine-sql/src/spark_fused_star_join.rs`:
  - Fuses 1-way and 2-way `CollectLeft` inner equi-joins (integer-keyed dimension tables) with `Partial` `AggregateExec` (`count(*)`, `sum(probe op build)`), using shared `OnceCell` dimension lookup tables (dense direct LUT with exact multi-key hash fallback) and dictionary-encoded build group columns in L1-resident flat accumulators — eliminating intermediate join batch copies, dimension string duplication, and arithmetic array allocations.
  - 100M-row Parquet 3-way star join + agg: **562.1 ms** (**9.31×** faster than Spark 4.3.0, **1.63×** faster than DuckDB 2.0.1).
  - 5M × 100k Parquet join + agg: **36.9 ms** (**7.01×** faster than Spark 4.3.0, **1.61×** faster than DuckDB 2.0.1).
- **~9× faster scalar Python `@udf`**: switched scalar Python UDF execution (`eval_type 100` & `101`) to Arrow IPC batches with a parallel worker pool instead of per-row JSON serialization.

### Added
- **Spark 4.3.0–compatible native CSV & JSON file writers** (`crates/engine-sql/src/spark_text_write.rs`):
  - Full byte-for-byte parity with Apache Spark 4.3.0 defaults (verified 11/11 against Spark 4.3.0):
    - `TIMESTAMP` (LTZ) formatted in the session time zone (`2024-03-05T01:02:03.000-03:00` or `Z` in UTC) and `TIMESTAMP_NTZ` without offset (`2024-03-05T01:02:03.000`).
    - Binary columns encoded as Base64 in JSON (`"AQ=="`) and bracketed uppercase hex in CSV (`[01 02 FF]`).
    - CSV write defaults matching Spark: `ignoreLeadingWhiteSpace=true`, `ignoreTrailingWhiteSpace=true`, and `emptyValue='""'` (distinct from `NULL`).
  - Full per-write options across local disk, cloud object storage, `partitionBy`, `sortBy`, streaming sinks, and compression codecs:
    - CSV: `header`, `sep`/`delimiter`, `quote`, `escape`, `escapeQuotes`, `charToEscapeQuoteEscaping`, `quoteAll`, `nullValue`, `emptyValue`, `ignoreLeadingWhiteSpace`, `ignoreTrailingWhiteSpace`, `dateFormat`, `timestampFormat`, `timestampNTZFormat`, `lineSep`, `encoding`/`charset`, `nanValue`, `positiveInf`, `negativeInf`, `timezone`.
    - JSON: `dateFormat`, `timestampFormat`, `timestampNTZFormat`, `lineSep`, `encoding`/`charset`, `ignoreNullFields` (including `spark.sql.jsonGenerator.ignoreNullFields` default), `pretty`, `timezone`.
- **Full Spark XML options** in `from_xml`, `to_xml`, and `schema_of_xml` (`crates/engine-sql/src/spark_xml.rs`): added support for `attributePrefix`, `valueTag`, `rowTag`, `nullValue`, `ignoreSurroundingSpaces`, `excludeAttribute`, `mode` (`PERMISSIVE`/`FAILFAST`), `columnNameOfCorruptRecord`, `treatEmptyValuesAsNulls`, `timestampNTZFormat`, and `timezone`.
- **Reproducible benchmark suite (`tools/bench/`)**:
  - Versioned `tools/bench/run_benchmark.py`, `tools/bench/run.sh`, and `tools/bench/README.md` with equal-resource cgroup/CPU caps (`4 cores / 3 GB RAM`), exact result verification, and `VmHWM` peak RSS tracking.
  - Added configurable multi-file Big Data Parquet benchmarks (`BIGDATA=1`, `BIGDATA_ROWS=50000000` / `100000000`: 100M-row scan + multi-key `GROUP BY`, 100M-row 3-way star join, 100M-row Top-20 sort, and 100M-row scan → 50M-row Snappy Parquet ETL write).

### Fixed
- **Post-join `df["col"]` alias leak** (`crates/engine-connect/src/lib.rs`): stopped applying join-side qualifier aliases to unrelated plans referencing the same base DataFrame after a join by column name (`a.join(b, "id")`, then `a.select(a["id"])`), preventing `UNRESOLVED_COLUMN ... __spark_connect_join_left0` errors and unbounded session alias map growth.
- **Arrow `@udf` return-type coercion (`eval_type 100` & `101`)** (`crates/engine-connect/src/python_udf.rs`): aligned fallback return-type coercion with Spark 4.3 (`pyspark/sql/conversion.py`) for `string` (`1 -> '1'`, `[1] -> '[1]'`), integer (`1.0`/`1.5`/`'1' -> 1`, rejecting `bool` and int32 overflow), `double` (`1`/`True -> 1.0`), and `boolean` (`1 -> True`) while keeping zero overhead on the fast path.
- **`FROM VALUES (...) t(cols) PIVOT/UNPIVOT`** (`crates/engine-sql/src/spark_values_rewrite.rs`): automatically parenthesizes inline `VALUES (...)` tables before `PIVOT`/`UNPIVOT` clauses so unparenthesized `FROM VALUES ... t(cols) PIVOT/UNPIVOT` parses and executes cleanly like Spark 4.3.0.
- **`p130` & `p134` SQL/Connect parity divergences**:
  - `CAST(DECIMAL(38,0) AS BIGINT)` overflow with `spark.sql.ansi.enabled=false` now wraps modulo 2⁶⁴ instead of returning `NULL`.
  - `parse_json` duplicate object keys now fail with `org.apache.spark.SparkException: [MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: ...` matching Spark 4.3.0 (`try_parse_json` continues returning `NULL`).
  - `LATERAL variant_explode(col)` now parses and emits non-nullable `pos` and `value` columns (`variant_explode_outer` remains nullable).
  - `from_json` with partially invalid array elements now yields `NULL` for the array instead of `[1, NULL]`.
  - `to_json` now supports nested maps with non-string keys at arbitrary nesting depths.
  - `spark_partition_id()` now has non-nullable `INT` type.
  - `UNICODE_AI` `COUNT(DISTINCT)` now matches Spark 4.3.0 (`28/28`), and `locate` collation errors include the exact expression text.
  - Structured Streaming `RealTime` trigger in `append` mode now raises `AnalysisException` (matching Spark).
  - Week-based datetime patterns (`YYYY`/`ww`, `INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN`) now map to `SparkIllegalArgumentException` / `IllegalArgumentException`.
  - `format_string` / `printf` now reject floating-point conversions on `Decimal` (`IllegalArgumentException: f != org.apache.spark.sql.types.Decimal`) and missing positional arguments (`IllegalArgumentException: Format specifier '%...'`).

### Engineering, Builds & Documentation
- **~4–5× faster CI/Release builds & ~3× smaller distribution archives**:
  - Unified `connect`, `master`, and `worker` into a single multicall binary (`spark-rust-bin`, dispatching by `argv[0]` symlink or subcommand while keeping standalone `connect`/`master`/`worker`/`sql` Cargo binaries intact). Tarballs (`deploy/package.sh`), Python wheels (`deploy/build-wheel.sh`), and Docker images (`deploy/docker/Dockerfile`) now ship a single stripped binary (~3× smaller) instead of three duplicate copies.
  - Enabled the parallel `mold` linker across `.github/workflows/release.yml`, `ci.yml`, and `e2e-integration.yml`, raised `[profile.release]` `codegen-units = 16` + `strip = "symbols"`, disabled debuginfo for external crates in `[profile.dev.package."*"]`, and switched E2E packaging builds to `LTO=off` (fixing the 60-minute E2E timeout and invalid `spark_rust.connect` kwargs in E2E Test 2).
- **Zero compiler warnings**: resolved all 113 compiler warnings across `ballista-core`, `ballista-scheduler`, `engine-ml`, `engine-sql`, `engine-connect`, `engine-cluster`, and `engine-platform` (`cargo check --workspace` and `cargo build --release` compile with 0 warnings).
- Cleaned stale roadmap notes in `docs/roadmap.md`, fixed rounding (`5.3×` → `5.2×`), and updated `README.md`, `README.pt-BR.md`, `docs/en/compatibility.md`, `docs/pt/compatibilidade.md`, `docs/en/getting-started.md`, `docs/pt/primeiros-passos.md`, and `tools/bench/README.md` with `v1.0.1` results and the 100M-row Big Data benchmark.

---

## [1.0.0] - 2026-12-30

### Added
- **Initial Apache Spark 4.3.0–compatible Rust engine release** (Linux `x86_64` & `aarch64`):
  - Native Spark SQL & DataFrame engine over Apache DataFusion and Apache Arrow (574/574 SQL built-ins audited, ANSI arithmetic/overflow, decimals, temporal types/time zones, windows, `LATERAL`, JSON/XML/CSV/Parquet/ORC/Avro/Protobuf, ICU4X collations, HLL/Theta/Tuple/KLL sketches).
  - Native **Spark Connect 4.3.0** gRPC server with ZSTD plan compression, reattachable execution, canonical `sameSemantics`, deterministic `semanticHash`, catalog APIs, Python Data Source API (batch & streaming with crash-safe checkpointed `commit(end)` replay), and Spark Declarative Pipelines (all 9 subcommands including AUTO CDC SCD1/SCD2).
  - Lakehouse formats & object storage (`s3://`, `gs://`, `abfss://`, `oci://`, zero Hadoop JARs): **Delta Lake**, **Apache Iceberg**, and **AI-Lake** (`format("ailake")` vector Parquet + HNSW/IVF-PQ index and `ailake_search(...)` SQL kNN table function).
  - Distributed cluster runtime (Apache Ballista + Arrow Flight shuffle), HA leader failover, two-phase lease-fenced `WriteCommitLedger` with heartbeat and safe overwrite backup/restore, multi-host GraphX BSP/Pregel with superstep checkpointing, streaming MLlib (`LinearRegression` with `weightCol`, `KMeans`, `NaiveBayes`) + bidirectional Spark 4.3.0 Parquet persistence across 13 models, and distributed `mapInPandas` + Python RDD adapter (`python/spark_rust_rdd.py`).
  - Lakehouse platform (Unity Catalog with RBAC/grants/row filters/column masks/lineage, DAG jobs, pipelines, web UI) and optional JVM bridge + DuckDB/DuckLake plugins.
  - Linux distribution packaging (`SPARK_HOME`-style tarball + `deploy/install.sh`), PEP 600 Python wheels (`manylinux_2_39`), 3-mode CLI launcher (`local`, `standalone`, `k8s`), and multi-arch GHCR Docker images (`linux/amd64`, `linux/arm64`).
