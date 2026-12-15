[Português](../pt/arquitetura.md) | **English**

# Architecture

```
 PySpark / Scala / Java clients ──────Spark Connect (gRPC, Arrow)──► connect
                                                                        │
                                      local mode: runs the plan itself  │ cluster mode
                                                                        ▼
                              master (scheduler + UI + platform APIs) ──► workers
                                                                   Arrow Flight shuffle
 optional, out of process:  JVM bridge (Java/Scala UDFs, JARs)   Python workers (UDFs)   duckdb (DuckLake)
```

## Rule: where a feature lives

1. If it can be built with open protocols, documented formats or native code,
   it belongs to the Rust engine: SQL, functions, connectors, optimizer,
   execution, streaming and the Connect protocol.
2. Only code that exists solely as Java/Scala bytecode or a `.jar` runs in the
   JVM bridge, a separate process reached over gRPC.
3. A feature missing in Rust is never forwarded to the JVM: it fails with an
   explicit error until it is implemented natively.

## Crates

| Crate | Role |
|---|---|
| `engine-sql` | Spark SQL on DataFusion/Arrow: Spark dialect, types, functions, name rules, readers/writers, Delta, object storage |
| `engine-connect` | Spark Connect 4.3.0 server: plans, commands, artifacts, Python/JVM/DuckDB plugins, ML commands |
| `engine-cluster` | distributed execution on Ballista: master, workers, plan codecs |
| `engine-platform` | Unity Catalog, declarative pipelines, jobs, ingestion, web UI and REST APIs |
| `engine-ml`, `engine-graph` | native MLlib algorithms and graph processing |
| `engine-core`, `engine-rdd` | local plan/execution core and Rust RDD API |
| `engine-spi` | contract for out-of-process plugins |
| `apps/spark-rust` | binaries: `connect`, `master`, `worker`, `sql` |
| `plugins/jvm-bridge` | the JVM bridge (Gradle project, outside the Cargo workspace) |

## Query path

1. A client sends a Spark Connect plan (relations and expressions in
   protobuf), or SQL text.
2. `engine-connect` turns it into a DataFusion logical plan. SQL text first
   goes through Spark rewrites (dialect, literal types, output names,
   generators, `range`, ...).
3. Spark analyzer rules fix types and semantics (ANSI division, decimal
   promotion, casts, ...); DataFusion optimizes.
4. Local mode executes in the Connect process. Cluster mode sends the plan to
   the master, which splits it into stages for the workers; tables that only
   exist on the driver travel as Arrow data, Java/Scala UDFs as signed
   payloads.
5. Results return as Arrow batches with Spark's column names and types.
