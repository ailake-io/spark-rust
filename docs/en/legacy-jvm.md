[Português](../pt/jvm-legado.md) | **English**

# Legacy JVM code (Java, Scala, JARs)

The engine has no JVM. Code that only exists as Java/Scala bytecode runs in
the optional **JVM bridge**, a separate process started on first use. The
bridge is never a fallback for missing engine features: it runs only the JVM
code you register.

## Enable the bridge

```bash
cd plugins/jvm-bridge && gradle installDist
export SPARK_RUST_PLUGIN_HOME=$PWD/build/install/jvm-bridge   # on Connect and every worker
```

Docker: `WITH_JVM=1 deploy/docker/build.sh` builds an image with Java and the
bridge. On a cluster, Java/Scala UDFs travel inside the plan and run on the
workers' own bridges; set `SPARK_RUST_TOKEN` (or `SPARK_RUST_CLUSTER_SECRET`)
on every node, since those payloads are signed.

## What runs

| Case | How |
|---|---|
| A UDF class in a JAR (`UDF1`..`UDF22`) from PySpark | `spark.addArtifacts("udfs.jar")` + `spark.udf.registerJavaFunction("mask", "com.acme.Mask", StringType())` |
| UDAF from SQL | `CREATE [TEMPORARY] FUNCTION f AS 'com.acme.MyUdaf' USING JAR '/opt/u.jar'` (or `ADD JAR` first); like Spark's in-memory catalog, only `UserDefinedAggregateFunction`; other classes give `NO_HANDLER_FOR_UDAF` |
| JDBC | `spark.read.jdbc(...)`, `df.write.jdbc(...)`, `format("jdbc")`, `CREATE TEMPORARY VIEW v USING jdbc OPTIONS (...)`, `CREATE TABLE t USING jdbc OPTIONS (...)`; the driver comes from `ADD JAR`, `addArtifacts` or `SPARK_RUST_PLUGIN_CLASSPATH`. Runs Spark's own JDBC code (dialects, quoting, types, partitions) |
| `reflect` / `java_method` / `try_reflect` | any public static method, as in Spark; without a bridge only `UUID.randomUUID`/`fromString` and `URLDecoder.decode` |
| `image` source | PNG and JPEG (including CMYK/YCCK and progressive) decode natively in the engine, byte for byte with Spark 4.3.0's ImageIO; with the bridge, ImageIO-only formats (and any JPEG refused by the native decoder) use Spark's `ImageSchema.decode` |
| RDD Hadoop formats | with `spark_rust_rdd`: `saveAsHadoopFile`, `saveAsNewAPIHadoopFile`, `saveAsSequenceFile`, `saveAs*HadoopDataset`, `hadoopFile`, `newAPIHadoopFile`, `sequenceFile`, `*HadoopRDD`, with the Hadoop classes Spark ships |
| `foreachBatch` / `foreach(ForeachWriter)` from Scala/Java clients | run on the bridge with the Connect JVM client from `SPARK_HOME/jars/connect-repl` (the server needs `SPARK_HOME`); the batch arrives as a DataFrame of a Connect session to the engine |
| `ExecuteExternalCommand` (`ExternalCommandRunner`) | runs through `ExternalCommandProvider` on the JVM bridge, resolving the registered runner class on the bridge classpath and returning Spark 4.3.0's `SqlCommandResult` Arrow IPC `value: STRING` table |
| `StreamingQueryListener` (Python or Scala) | runs in the client, as in Spark 4; no bridge involved |
| Existing Java/Scala app | same code, on the Spark Connect JVM client (below) |
| Java/Scala lambdas defined in the app | `spark.addArtifact("my-app.jar")`, then `spark.udf().register(...)` |
| JARs known up front | `SPARK_RUST_PLUGIN_CLASSPATH=/opt/jars/a.jar:/opt/jars/b.jar` |
| `SparkContext` / RDD code | Spark Connect has no RDDs; `python/spark_rust_rdd.py` adds the common RDD API on top of DataFrames (`spark_rust_rdd.install()`) |

## Java/Scala applications

Use the official Spark Connect client (`org.apache.spark:spark-connect-client-jvm_2.13:4.x`):

```java
SparkSession spark = org.apache.spark.sql.connect.SparkSession.builder()
    .remote("sc://master:15002/;token=...").getOrCreate();
spark.addArtifact("my-app.jar");   // classes of the lambdas below
spark.udf().register("tag", (UDF1<Long, String>) v -> "v" + v, DataTypes.StringType);
spark.udf().registerJava("mask", "com.acme.Mask", DataTypes.StringType);
spark.sql("SELECT tag(id), mask('4111111111111111') FROM range(3)").show();
```

Run the JVM with `--add-opens=java.base/java.nio=ALL-UNNAMED` (Arrow needs it,
as with Apache Spark).

Tested: SQL, `groupBy`/`agg`, joins, lambda UDFs and JAR UDFs, locally and on
a two-worker Docker cluster.

## Security

The bridge runs user code, so:

- it listens on `127.0.0.1` only (change with `SPARK_RUST_PLUGIN_BIND`) and exits with the engine that started it;
- the `SPARK_RUST_PLUGIN_TOKEN` token never crosses the wire: the bridge proves it holds it (HMAC over an engine nonce) before receiving any data, and every call carries a one-time HMAC over the operation and its payload. The engine generates one token per process for the bridge it starts; when running the bridge by hand, set the same token on both sides;
- restricted sessions never call `reflect`, JDBC, Hadoop formats or Scala callbacks;
- classes uploaded with `addArtifact` (the Scala REPL's) are kept per session and only that session's callbacks load them.

## Uploaded JARs

`addArtifacts`/`addArtifact` store JARs under `SPARK_RUST_ARTIFACT_DIR`
(default: a private `spark-rust-artifacts-<uid>` directory; on Docker a shared
volume so workers see them). The bridge reloads its class loader when a new
JAR appears. One bridge serves the whole Connect server, so uploaded JARs are
visible to all of its sessions; run one Connect server per tenant when
sessions must not share code.
