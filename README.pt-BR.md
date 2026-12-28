**Português** | [English](README.md)

# spark-rust `v1.0.0`

Um motor de dados de alto desempenho **compatível com o Apache Spark 4.3.0**,
escrito em Rust e **sem necessidade de JVM**. Clientes Spark existentes se
conectam via **Spark Connect** e recebem os mesmos resultados, tipos, erros e
nomes de coluna do Apache Spark 4.3.0 — com uma fração da latência e do consumo
de memória. Roda em máquina única ou em cluster distribuído e inclui uma
plataforma lakehouse no estilo Databricks: Unity Catalog, pipelines declarativos,
jobs, ingestão e UI web.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

(spark.read.parquet("s3://bucket/vendas/")
      .where("pais = 'BR'")
      .groupBy("loja").agg(F.sum("valor").alias("total"))
      .orderBy(F.desc("total"))
      .show())
```

## Destaques da `v1.0.0`

- **Spark SQL e DataFrames (paridade com o Spark 4.3.0)** sobre Apache
  DataFusion e Apache Arrow: aritmética e overflow ANSI, decimais, datas/
  timestamps e fusos, janelas, geradores e `LATERAL`, JSON/XML,
  arrays/maps/structs, collations Unicode (ICU4X), Avro (todos os 6 codecs,
  `avroSchema`/`avroSchemaUrl`), Protobuf (incluindo `Any` e Google Well-Known
  Types), sketches (HLL, Theta, Tuple, KLL) e nomes de coluna e classes de erro
  iguais aos do Spark.
- **Servidor Spark Connect 4.3.0 completo**: 100% das variantes de `CommandType`
  e `RelType` — incluindo planos comprimidos ZSTD, execução reanexável
  (`ReattachExecute`/`ReleaseExecute`), `sameSemantics`/`semanticHash`,
  `addArtifacts`, análise de schema, comandos de catálogo, Python Data Source
  API (leitura e escrita) e Spark Declarative Pipelines (todos os 9 subcomandos,
  incluindo AUTO CDC SCD1/SCD2). PySpark, Scala/Java e outros clientes Connect
  funcionam sem alterações.
- **Arquivos, formatos lakehouse e object storage**: Parquet, CSV, JSON, ORC,
  Avro, XML, texto, Arrow, **Delta Lake**, **Apache Iceberg** e JDBC em disco
  local, `s3://`, `gs://`, `abfss://` e `oci://` — sem dependências Hadoop.
  Commits Delta e Iceberg em object storage são atômicos e diretórios de
  partição `k=v/` são descobertos automaticamente na leitura.
- **Structured Streaming**: watermarks, janelas tumbling/sliding/session,
  stream-stream joins (inner/outer/semi) e checkpoints resilientes a queda em
  disco local e object storage (`s3://`, `gs://`, `abfss://`).
- **MLlib, GraphX e workers Python**:
  - **MLlib**: treinamento em streaming e paralelo por partição
    (`LinearRegression` via TSQR, `KMeans`, `NaiveBayes`), paridade completa de
    estimadores (`LinearSVC`, `LogisticRegression`, `RandomForest`, `GBT`,
    `MLP`, `GLR`, `OneVsRest`, transformadores) e persistência Parquet
    bidirecional compatível com o Spark 4.3.0.
  - **GraphX**: execução distribuída BSP/Pregel sobre transportes in-process e
    TCP com combiners no emissor.
  - **UDFs Python e RDD**: UDFs escalares, Arrow e pandas, `mapInPandas`,
    `applyInPandas`, UDTFs e `python/spark_rust_rdd.py` em workers Python
    paralelos, incluindo execução distribuída nos executors Ballista via codecs
    autenticados com HMAC-SHA256.
- **Cluster e alta disponibilidade**: master + workers (Apache Ballista),
  shuffle via Arrow Flight, failover automático de líder com `WriteCommitLedger`
  idempotente e manifestos Docker Compose e Kubernetes prontos — sem YARN,
  Hadoop ou ZooKeeper.
- **Plataforma lakehouse**: Unity Catalog (grants, grupos, owners, row filters,
  column masks, linhagem, tokens pessoais e perfis `admin`/`writer`/`reader`),
  pipelines declarativos no estilo Lakeflow com expectations e CDC, jobs em DAG
  com retentativas e cron, ingestão incremental gerenciada e UI web.
  → [plataforma](docs/pt/plataforma.md)
- **Plugins opcionais**:
  - **Bridge JVM** (`plugins/jvm-bridge`): executa UDFs Java/Scala legadas,
    JARs, writers Hadoop RDD (`saveAsHadoop*`/`saveAsSequenceFile`), comandos
    externos e apps JVM do Spark Connect fora do processo, localmente ou no
    cluster. → [código JVM legado](docs/pt/jvm-legado.md)
  - **DuckDB e DuckLake**: lê tabelas DuckLake (com time travel) e executa
    consultas DuckDB pelo plugin externo `duckdb`.
    → [DuckDB e DuckLake](docs/pt/duckdb.md)

## Benchmarks (`v1.0.0`)

Medido sequencialmente com **recursos idênticos** (**4 núcleos de CPU** via
`taskset -c 0-3`, **3 GB de RAM** via cgroup `MemoryMax=3G`, Intel Core
i7-6820HQ), mediana de 5 execuções após 1 aquecimento. Todas as **14 consultas
produziram resultados idênticos** nos três motores. Os tempos do `spark-rust`
incluem a ida e volta completa do **Spark Connect (gRPC + Arrow)**, enquanto
Spark e DuckDB rodaram no próprio processo:

| Consulta | Spark 4.3.0 | spark-rust `v1.0.0` | DuckDB 1.5.3 | vs. Spark | vs. DuckDB |
|---|---:|---:|---:|---:|---:|
| agregação, 10M linhas | 222 ms | **36 ms** | 73 ms | **6,3×** | **2,0×** |
| `GROUP BY` 1.000 chaves, 10M linhas | 267 ms | **52 ms** | 248 ms | **5,1×** | **4,7×** |
| `GROUP BY` 1M chaves, 10M linhas | 1.646 ms | **355 ms** | 1.049 ms | **4,6×** | **3,0×** |
| join 5M × 1,7M | 1.205 ms | **86 ms** | 252 ms | **14,0×** | **2,9×** |
| ordenação 10M, `LIMIT 5` | 364 ms | **49 ms** | 232 ms | **7,4×** | **4,7×** |
| `concat` + `LIKE` em strings, 5M linhas | 366 ms | **100 ms** | 363 ms | **3,6×** | **3,6×** |
| Parquet join 5M × 100k + agregação | 375 ms | **62 ms** | 115 ms | **6,0×** | **1,8×** |
| Parquet ordenação 5M, `LIMIT 10` | 331 ms | **14 ms** | 53 ms | **23,3×** | **3,7×** |
| escrita Parquet 5M linhas (Snappy) | 766 ms | **474 ms** | 706 ms | **1,6×** | **1,5×** |
| **Pico RSS (`VmHWM`, suíte completa)** | 2.490 MB | **282 MB** | 798 MB | **8,8× menos** | **2,8× menos** |

- Mais rápido em **13 das 14 consultas** no geral (**10 de 10** sobre `range()`
  e **3 de 4** sobre Parquet).
- Mais rápido que o Apache Spark 4.3.0 em **14 de 14 consultas** (de 1,2× até
  23,3×), consumindo **8,8× menos memória**.
- Tabelas completas das 14 consultas, metodologia e ressalvas:
  [compatibilidade e benchmarks](docs/pt/compatibilidade.md).

## Início rápido

### Nó único

```bash
cargo build --release -p spark-rust
target/release/connect                         # Spark Connect em 127.0.0.1:15002
```

### Cluster local

```bash
target/release/master &                        # UI web em http://127.0.0.1:8080
target/release/worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 target/release/connect
```

### Docker Compose

```bash
deploy/docker/build.sh
SPARK_RUST_TOKEN=... docker compose -f deploy/docker/compose.yaml up
```

## Documentação

| Guia | Conteúdo |
|---|---|
| [Primeiros passos](docs/pt/primeiros-passos.md) | compilação, modo local e cluster, UDFs Python |
| [Implantação](docs/pt/implantacao.md) | máquinas, Docker, Kubernetes, object storage, segurança, variáveis de ambiente |
| [Compatibilidade e benchmarks](docs/pt/compatibilidade.md) | paridade com o Spark 4.3.0, tabelas completas de benchmark, Avro/Protobuf/collations |
| [Código JVM legado](docs/pt/jvm-legado.md) | UDFs Java/Scala, JARs, writers Hadoop RDD, apps JVM Connect |
| [DuckDB e DuckLake](docs/pt/duckdb.md) | tabelas DuckLake com time travel e consultas DuckDB |
| [Plataforma](docs/pt/plataforma.md) | Unity Catalog, pipelines declarativos, jobs em DAG, ingestão, UI web |
| [Arquitetura](docs/pt/arquitetura.md) | crates do workspace, motor de execução e ciclo de vida das consultas |

Registros de auditoria por função e inventários ficam em
[`docs/spark-4.3-compatibility.md`](docs/spark-4.3-compatibility.md),
[`compat/spark-4.3.0/`](compat/spark-4.3.0/SOURCES.md) e
[`docs/roadmap.md`](docs/roadmap.md).

## Diferenças arquiteturais aceitas

- **RDD / `SparkContext`**: o protocolo Spark Connect não inclui APIs RDD;
  `python/spark_rust_rdd.py` cobre a superfície comum sobre DataFrames e os
  formatos genéricos Hadoop (`saveAsHadoop*`, `saveAsSequenceFile`) rodam pelo
  [bridge JVM](docs/pt/jvm-legado.md) opcional.
- **`EXPLAIN` e ordem sem `ORDER BY`**: `EXPLAIN` descreve os planos físicos e
  lógicos do DataFusion em vez de Catalyst/codegen JVM, e consultas sem
  `ORDER BY` usam a ordem determinística própria do spark-rust.
- **Collations Unicode**: implementadas sobre ICU4X (o Spark usa ICU4J); todas
  as 20 collations/locales e 14 expressões auditadas coincidem com o Spark
  4.3.0, podendo haver diferenças pontuais de tabela entre versões ICU fora da
  matriz auditada ([detalhes](docs/pt/compatibilidade.md)).
