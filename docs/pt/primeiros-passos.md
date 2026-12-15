**Português** | [English](../en/getting-started.md)

# Primeiros passos

## Compilar

Requisitos: Rust (stable) e um compilador C. Sem JDK.

```bash
cargo build --release -p spark-rust     # target/release/{connect,master,worker,sql}
```

## Modo local: um processo

```bash
target/release/connect                  # Spark Connect em 127.0.0.1:15002
```

```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()

df = spark.range(1_000_000).withColumn("k", F.col("id") % 3)
df.groupBy("k").agg(F.count("*"), F.sum("id")).orderBy("k").show()
spark.sql("SELECT 3 / 2, typeof(1L)").show()
spark.read.parquet("s3://bucket/eventos/").where("pais = 'BR'").count()
```

Qualquer cliente Spark Connect 4.x funciona: PySpark (`pyspark[connect]` ou o
pacote `pyspark-client`), o cliente Scala/Java e outros.

## Modo cluster

```bash
target/release/master &                            # 127.0.0.1:7077, UI http://127.0.0.1:8080
target/release/worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 target/release/connect
```

Para várias máquinas, Docker e Kubernetes, veja [implantação](implantacao.md).

## UDFs Python

UDFs Python, pandas UDFs, `mapInPandas`/`applyInPandas` e UDTFs rodam em
processos worker Python, como no Spark. Aponte o servidor para um Python com
`pyarrow` e `pandas`:

```bash
SPARK_RUST_PYTHON_EXECUTABLE=/caminho/venv/bin/python target/release/connect
```

## Demo SQL sem cliente

```bash
cargo run -p spark-rust --bin sql
```

## Próximos passos

- [Compatibilidade e benchmarks](compatibilidade.md)
- [Código JVM legado](jvm-legado.md)
- [DuckDB e DuckLake](duckdb.md)
- [Plataforma: Unity Catalog, pipelines, jobs](plataforma.md)
