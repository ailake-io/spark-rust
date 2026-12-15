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
| UDF class in a JAR (`UDF1`..`UDF22`) from PySpark | `spark.addArtifacts("udfs.jar")` + `spark.udf.registerJavaFunction("mask", "com.acme.Mask", StringType())` |
| Existing Java/Scala app | unchanged code on the Spark Connect JVM client (below) |
| Java/Scala lambdas defined in the app | `spark.addArtifact("my-app.jar")`, then `spark.udf().register(...)` |
| JARs known in advance | `SPARK_RUST_PLUGIN_CLASSPATH=/opt/jars/a.jar:/opt/jars/b.jar` |
| `SparkContext` / RDD code | **not supported**, in Spark Connect as in Apache Spark: port it to DataFrames |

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

## Uploaded JARs

`addArtifacts`/`addArtifact` store JARs under `SPARK_RUST_ARTIFACT_DIR`
(default: a private `spark-rust-artifacts-<uid>` directory; on Docker a shared
volume so workers see them). The bridge reloads its class loader when a new
JAR appears. One bridge serves the whole Connect server, so uploaded JARs are
visible to all of its sessions; run one Connect server per tenant when
sessions must not share code.
