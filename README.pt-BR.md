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

- **Spark SQL e DataFrames (compatibilidade com o Spark 4.3.0)** sobre Apache
  DataFusion e Apache Arrow: aritmética e overflow ANSI, decimais, datas/
  timestamps e fusos, janelas, geradores e `LATERAL` (decorrelacionado + cache
  limitado de fallback), JSON/XML, arrays/maps/structs, collations Unicode
  (ICU4X), Avro (todos os 6 codecs, `avroSchema`/`avroSchemaUrl` via
  HTTP/HTTPS/`file:`, leitura particionada em `s3://`, bytes exatos de
  `to_avro`), Protobuf (incluindo `Any` e Google Well-Known Types), sketches
  (HLL, Theta, Tuple, KLL) e nomes de coluna e classes de erro iguais aos do
  Spark.
- **Servidor Spark Connect 4.3.0** com suporte a planos comprimidos ZSTD, execução reanexável
  (`ReattachExecute`/`ReleaseExecute`), `sameSemantics` canônico e
  `semanticHash` determinístico entre processos,
  `addArtifacts`, análise de schema, comandos de catálogo, Python Data Source
  API (leitura e escrita) e Spark Declarative Pipelines (todos os 9 subcomandos,
  incluindo AUTO CDC SCD1/SCD2). [Compatibilidade e pendências](docs/pt/compatibilidade.md#diferenças-conhecidas).
- **Arquivos, formatos lakehouse e object storage**: Parquet, CSV, JSON, ORC,
  Avro, XML, texto, Arrow, **Delta Lake**, **Apache Iceberg** e JDBC em disco
  local, `s3://`, `gs://`, `abfss://` e `oci://` — sem dependências Hadoop.
  Commits Delta e Iceberg em object storage são atômicos e diretórios de
  partição `k=v/` são descobertos automaticamente na leitura.
- **Structured Streaming**: watermarks, janelas tumbling/sliding/session,
  stream-stream joins (inner/outer/semi, inclusive compostos com
  `dropDuplicates` e agregações com janela e watermark em modo `append`),
  Python `DataSource.streamReader` com offsets em checkpoint e checkpoints
  resilientes a queda em disco local e object storage (`s3://`, `gs://`,
  `abfss://`).
- **MLlib, GraphX e workers Python**:
  - **MLlib**: treinamento em streaming e paralelo por partição
    (`LinearRegression` via TSQR ponderado com `weightCol`, `KMeans`,
    `NaiveBayes`), suporte a estimadores (`LinearSVC`, `LogisticRegression`,
    `RandomForest`, `GBT`, `MLP`, `GLR`, `OneVsRest`, transformadores) e
    persistência Parquet bidirecional validada ao vivo com o Spark 4.3.0 em
    **13 modelos**.
  - **GraphX**: execução distribuída BSP/Pregel sobre transportes in-process e
    TCP multi-host (`TcpBspCluster::bind_hosts` / alocação de workers do
    scheduler) com combiners no emissor, timeouts de detecção de queda de peer
    e checkpoints por superstep validados em containers Docker independentes.
  - **UDFs Python e RDD**: UDFs escalares, Arrow e pandas, `mapInPandas`
    planejado via `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` →
    `PythonMapPartitionsExec` (com codecs Ballista assinados por HMAC-SHA256 e
    fatiamento de partições globais, validado com `SIGKILL` de worker em
    cluster multi-host), `applyInPandas`, UDTFs e `python/spark_rust_rdd.py`
    (com `cartesian` distribuído, `saveAsTextFile` com 1 arquivo por partição
    em local/object storage e todos os 7 codecs, e perfil de hash configurável
    via `SPARK_RUST_PYSPARK_HASH_PROFILE`).
- **Cluster e alta disponibilidade**: master + workers (Apache Ballista),
  shuffle via Arrow Flight, failover de líder, retentativa de escrita em staging
  com `WriteCommitLedger` em duas fases com fencing de lease (locks exclusivos
  com renovação condicional, bloqueio de escritor expirado, recuperação de
  órfãos na janela de queda e coordenação de retentativas concorrentes) e
  manifestos Docker Compose e Kubernetes prontos — sem YARN, Hadoop ou
  ZooKeeper.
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

| Consulta | Spark 4.3.0 | spark-rust `v1.0.0` | DuckDB 2.0.1 | vs. Spark | vs. DuckDB |
|---|---:|---:|---:|---:|---:|
| agregação, 10M linhas | 158 ms | **28 ms** | 32 ms | **5,7×** | **1,2×** |
| `GROUP BY` 1.000 chaves, 10M linhas | 220 ms | **42 ms** | 121 ms | **5,3×** | **2,9×** |
| `GROUP BY` 1M chaves, 10M linhas | 1.290 ms | **209 ms** | 587 ms | **6,2×** | **2,8×** |
| join 5M × 1,7M | 1.078 ms | **67 ms** | 232 ms | **16,1×** | **3,5×** |
| ordenação 10M, `LIMIT 5` | 284 ms | **35 ms** | 146 ms | **8,2×** | **4,2×** |
| `concat` + `LIKE` em strings, 5M linhas | 308 ms | **86 ms** | 304 ms | **3,6×** | **3,6×** |
| Parquet filtro + `GROUP BY` 1k chaves, 5M linhas | 298 ms | **36 ms** | 40 ms | **8,2×** | **1,1×** |
| Parquet join 5M × 100k + agregação | 253 ms | **49 ms** | 65 ms | **5,2×** | **1,3×** |
| Parquet ordenação 5M, `LIMIT 10` | 242 ms | **12 ms** | 33 ms | **20,6×** | **2,8×** |
| escrita Parquet 5M linhas (Snappy) | 544 ms | **115 ms** | 340 ms | **4,7×** | **3,0×** |
| **Pico RSS (`VmHWM`, suíte completa)** | 2.398 MB | **276 MB** | 462 MB | **8,7× menos** | **1,7× menos** |

- Mais rápido em **14 das 14 consultas** frente a **ambos** Apache Spark 4.3.0
  (de 1,3× até 20,6×) e DuckDB 2.0.1 (**10 de 10** sobre `range()` e **4 de 4**
  sobre Parquet, de 1,1× até 4,2×), mesmo incluindo toda a ida e volta
  cliente-servidor do Spark Connect gRPC+Arrow.
- Consome **8,7× menos memória** que o Apache Spark 4.3.0 e **1,7× menos** que
  o DuckDB 2.0.1.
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
  4.3.0, com um caso-limite conhecido entre ICU4J e ICU4X
  (`UNICODE_AI COUNT(DISTINCT)` 28 no Spark vs. 27 no ICU4X pela inconsistência
  interna do ICU4J em `"ss"` vs. `"ß"`) e possíveis nuances de tabela ICU fora
  da matriz auditada ([detalhes](docs/pt/compatibilidade.md)).
