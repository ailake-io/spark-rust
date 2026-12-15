[Português](../pt/primeiros-passos.md) | **English**

# Getting started

## Build

Requirements: Rust (stable) and a C toolchain. No JDK.

```bash
cargo build --release -p spark-rust     # target/release/{connect,master,worker,sql}
```

## Local mode: one process

```bash
target/release/connect                  # Spark Connect on 127.0.0.1:15002
```

```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()

df = spark.range(1_000_000).withColumn("k", F.col("id") % 3)
df.groupBy("k").agg(F.count("*"), F.sum("id")).orderBy("k").show()
spark.sql("SELECT 3 / 2, typeof(1L)").show()
spark.read.parquet("s3://bucket/events/").where("country = 'BR'").count()
```

Any Spark Connect 4.x client works: PySpark (`pyspark[connect]` or the
`pyspark-client` package), the Scala/Java client, and others.

## Cluster mode

```bash
target/release/master &                            # 127.0.0.1:7077, UI http://127.0.0.1:8080
target/release/worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 target/release/connect
```

For several machines, Docker and Kubernetes see [deployment](deployment.md).

## Python UDFs

Python UDFs, pandas UDFs, `mapInPandas`/`applyInPandas` and UDTFs run in
Python worker processes, as in Spark. Point the server to a Python that has
`pyarrow` and `pandas`:

```bash
SPARK_RUST_PYTHON_EXECUTABLE=/path/to/venv/bin/python target/release/connect
```

## SQL demo without a client

```bash
cargo run -p spark-rust --bin sql
```

## Next

- [Compatibility and benchmarks](compatibility.md)
- [Legacy JVM code](legacy-jvm.md)
- [DuckDB and DuckLake](duckdb.md)
- [Platform: Unity Catalog, pipelines, jobs](platform.md)
