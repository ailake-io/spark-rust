[Português](../pt/primeiros-passos.md) | **English**

# Getting started

## Install (Linux `x86_64` / `aarch64`)

### Distribution archive (Apache Spark `SPARK_HOME` layout)

```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/develop/deploy/install.sh | bash
spark-rust start-connect-server         # Mode 1 — Single-node (127.0.0.1:15002)
spark-rust start-all                    # Mode 2 — Standalone cluster (master :7077, UI :8080, worker, connect)
spark-rust k8s deploy --workers 4       # Mode 3 — Kubernetes cluster
```

To package from a local checkout: `deploy/package.sh` produces
`dist/spark-rust-1.0.0-bin-linux-<arch>.tar.gz` (install offline via
`deploy/install.sh --tarball ...`, uninstall via `deploy/install.sh --uninstall`).

### Python wheel (`pip install spark-rust`)

Prebuilt Linux tarballs and PEP 600 wheels (`manylinux_2_39_<arch>`) target
`glibc >= 2.39` (Ubuntu 24.04+, Debian 13+, Fedora 40+); for older distros use
the Docker image below or build locally with `deploy/install.sh --from-source`.

```bash
deploy/build-wheel.sh
pip install dist/spark_rust-1.0.0-py3-none-manylinux_*_<arch>.whl
```

```python
import spark_rust
spark = spark_rust.connect(mode="local", rdd=True)         # Mode 1: single-node
# spark = spark_rust.connect(mode="standalone", workers=2) # Mode 2: distributed standalone
# spark = spark_rust.connect(mode="k8s", namespace="default") # Mode 3: Kubernetes
```

### Published Docker image (GHCR — `linux/amd64` & `linux/arm64`)

```bash
docker pull ghcr.io/ailake-io/spark-rust:1.0.0
docker run --rm -p 15002:15002 -e SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
  ghcr.io/ailake-io/spark-rust:1.0.0 connect
```

## Build from source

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

End scripts with `spark.stop()`. With Python 3.14 and grpcio 1.86, a script
that exits without it can hang in gRPC's cleanup; this also happens against
Apache Spark's own Connect server.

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
`pyarrow`, `pandas`, `cloudpickle` and `py4j`, plus whatever your functions
import, and start it with `SPARK_HOME` set to the Spark 4.x distribution whose
`python/` the clients use (the workers load PySpark from there):

```bash
SPARK_HOME=/path/to/spark-4.3.0 \
SPARK_RUST_PYTHON_EXECUTABLE=/path/to/venv/bin/python target/release/connect
```

## Polars

Polars works with spark-rust through Arrow, with no extra setup on the server:

- `pl.from_arrow(df.toArrow())` brings a DataFrame to Polars, and
  `spark.createDataFrame(pl_df.to_arrow())` sends one back;
- `pl.read_delta` / `pl.scan_delta` read catalog tables straight from their
  storage location, and spark-rust reads Delta and Parquet written by Polars;
- Polars runs inside `mapInArrow` / `mapInPandas` when the workers' Python
  has `polars` installed.

## SQL demo without a client

```bash
cargo run -p spark-rust --bin sql
```

## Next

- [Compatibility and benchmarks](compatibility.md)
- [Legacy JVM code](legacy-jvm.md)
- [DuckDB and DuckLake](duckdb.md)
- [Platform: Unity Catalog, pipelines, jobs](platform.md)
