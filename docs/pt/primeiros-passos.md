**Português** | [English](../en/getting-started.md)

# Primeiros passos

## Instalar (Linux `x86_64` / `aarch64`)

### Distribuição no estilo `SPARK_HOME` do Apache Spark

```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/develop/deploy/install.sh | bash
spark-rust start-connect-server         # Modo 1 — Single-node (127.0.0.1:15002)
spark-rust start-all                    # Modo 2 — Cluster Standalone (master :7077, UI :8080, worker, connect)
spark-rust k8s deploy --workers 4       # Modo 3 — Cluster Kubernetes
```

Para empacotar localmente: `deploy/package.sh` gera
`dist/spark-rust-1.0.0-bin-linux-<arch>.tar.gz` (instale offline com
`deploy/install.sh --tarball ...`, remova com `deploy/install.sh --uninstall`).

### Pacote Python (`pip install spark-rust`)

Os tarballs Linux pré-compilados e wheels PEP 600 (`manylinux_2_39_<arch>`)
requerem `glibc >= 2.39` (Ubuntu 24.04+, Debian 13+, Fedora 40+); em distros
mais antigas, use a imagem Docker abaixo ou compile com
`deploy/install.sh --from-source`.

```bash
deploy/build-wheel.sh
pip install dist/spark_rust-1.0.0-py3-none-manylinux_*_<arch>.whl
```

```python
import spark_rust
spark = spark_rust.connect(mode="local", rdd=True)            # Modo 1: single-node
# spark = spark_rust.connect(mode="standalone", workers=2)    # Modo 2: standalone distribuído
# spark = spark_rust.connect(mode="k8s", namespace="default") # Modo 3: Kubernetes
```

### Imagem Docker publicada (GHCR — `linux/amd64` e `linux/arm64`)

```bash
docker pull ghcr.io/ailake-io/spark-rust:1.0.0
docker run --rm -p 15002:15002 -e SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
  ghcr.io/ailake-io/spark-rust:1.0.0 connect
```

## Compilar do código-fonte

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
