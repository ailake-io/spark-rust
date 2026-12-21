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

Termine scripts com `spark.stop()`. Com Python 3.14 e grpcio 1.86, um script
que sai sem isso pode travar na limpeza do gRPC; isso também acontece com o
servidor Connect do próprio Apache Spark.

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
`pyarrow`, `pandas`, `cloudpickle` e `py4j`, além do que suas funções
importarem, e inicie-o com `SPARK_HOME` apontando para a distribuição Spark 4.x
cujo `python/` os clientes usam (os workers carregam o PySpark de lá):

```bash
SPARK_HOME=/caminho/spark-4.3.0 \
SPARK_RUST_PYTHON_EXECUTABLE=/caminho/venv/bin/python target/release/connect
```

## Polars

O Polars funciona com o spark-rust via Arrow, sem configuração extra no servidor:

- `pl.from_arrow(df.toArrow())` leva um DataFrame para o Polars, e
  `spark.createDataFrame(pl_df.to_arrow())` traz de volta;
- `pl.read_delta` / `pl.scan_delta` leem as tabelas do catálogo direto do
  local de armazenamento, e o spark-rust lê Delta e Parquet gravados pelo Polars;
- o Polars roda dentro de `mapInArrow` / `mapInPandas` quando o Python dos
  workers tem `polars` instalado.

## Demo SQL sem cliente

```bash
cargo run -p spark-rust --bin sql
```

## Próximos passos

- [Compatibilidade e benchmarks](compatibilidade.md)
- [Código JVM legado](jvm-legado.md)
- [DuckDB e DuckLake](duckdb.md)
- [Plataforma: Unity Catalog, pipelines, jobs](plataforma.md)
