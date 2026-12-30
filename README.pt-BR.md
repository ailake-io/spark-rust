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
  timestamps e fusos, janelas, subconsultas `IN`/`NOT IN` multi-valor (SQL
  3VL), geradores e `LATERAL` (decorrelacionado + subconsultas aninhadas +
  cache limitado de fallback), JSON/XML, arrays/maps/structs, collations
  Unicode (ICU4X), Avro (todos os 6 codecs, `avroSchema`/`avroSchemaUrl` via
  HTTP/HTTPS/`file:`, leitura particionada em `s3://`, bytes exatos de
  `to_avro`), Protobuf (incluindo `Any` e Google Well-Known Types), sketches
  (HLL, Theta, Tuple, KLL) e nomes de coluna e classes de erro iguais aos do
  Spark.
- **Servidor Spark Connect 4.3.0** com suporte a planos comprimidos ZSTD, execução reanexável
  (`ReattachExecute`/`ReleaseExecute`), `sameSemantics` canônico e
  `semanticHash` determinístico entre processos,
  `addArtifacts`, análise de schema, comandos de catálogo, Python Data Source
  API (batch e streaming) e Spark Declarative Pipelines (todos os 9
  subcomandos, incluindo AUTO CDC SCD1/SCD2). [Compatibilidade e diferenças conhecidas](docs/pt/compatibilidade.md#diferenças-conhecidas).
- **Arquivos, formatos lakehouse e object storage**: Parquet, CSV, JSON, ORC,
  Avro, XML, texto, Arrow, **Delta Lake**, **Apache Iceberg**, **AI-Lake**
  (Parquet vetorial + índice HNSW/IVF-PQ embutido via `format("ailake")` em
  leitura/escrita com opções `embeddingColumn`/`metric`/`precision`/`hnswM`/
  `hnswEfConstruction`/`includeEmbeddings`/`queryVector` e a função de tabela
  SQL `ailake_search(...)` para kNN em arquivos únicos ou diretórios
  multi-arquivo locais e em object storage) e JDBC em disco local, `s3://`,
  `gs://`, `abfss://` e `oci://` — sem dependências Hadoop. Commits Delta e
  Iceberg em object storage são atômicos e diretórios de partição `k=v/` são
  descobertos automaticamente na leitura.
- **Structured Streaming**: watermarks, janelas tumbling/sliding/session,
  stream-stream joins (inner/outer/semi, inclusive compostos com
  `dropDuplicates` e agregações com janela e watermark em modo `append`),
  Python `DataSource.streamReader` com offsets em checkpoint e retomada
  resiliente de `commit(end)` pendente após queda, e checkpoints resilientes a
  queda em disco local e object storage (`s3://`, `gs://`, `abfss://`).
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
    (com `cartesian` distribuído com spill em disco, `saveAsTextFile` em
    streaming com 1 arquivo por partição em local/object storage nos 7 codecs
    e limpeza sob cancelamento abrupto, além de perfil de hash configurável via
    `SPARK_RUST_PYSPARK_HASH_PROFILE`).
- **Cluster e alta disponibilidade**: master + workers (Apache Ballista),
  shuffle via Arrow Flight, failover de líder, retentativa de escrita em staging
  com `WriteCommitLedger` em duas fases com fencing de lease (locks exclusivos
  com heartbeat automático durante staging/backup/promoção/commit, recuperação
  de overwrite em fases `BackingUp`/`Promoting`, preservação segura de backup,
  limpeza cercada sem corrida validada ao vivo em MinIO `s3://` e recuperação
  idempotente de `_SUCCESS`) e manifestos Docker Compose e Kubernetes prontos —
  sem YARN, Hadoop ou ZooKeeper.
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
| agregação, 10M linhas | 158,3 ms | **27,8 ms** | 32,4 ms | **5,7×** | **1,2×** |
| `GROUP BY` 1.000 chaves, 10M linhas | 219,7 ms | **41,9 ms** | 121,2 ms | **5,3×** | **2,9×** |
| `GROUP BY` 1M chaves, 10M linhas | 1.290,1 ms | **208,7 ms** | 586,9 ms | **6,2×** | **2,8×** |
| join 5M × 1,7M | 1.078,3 ms | **67,0 ms** | 231,7 ms | **16,1×** | **3,5×** |
| `count(DISTINCT)`, 10M linhas | 249,5 ms | **67,2 ms** | 231,0 ms | **3,7×** | **3,4×** |
| ordenação 10M, `LIMIT 5` | 284,1 ms | **34,8 ms** | 146,2 ms | **8,2×** | **4,2×** |
| janela `row_number()`, 2M linhas | 302,6 ms | **147,3 ms** | 179,2 ms | **2,1×** | **1,2×** |
| `concat` + `LIKE` em strings, 5M linhas | 307,5 ms | **85,5 ms** | 304,1 ms | **3,6×** | **3,6×** |
| CTE + filtro, 20M linhas | 72,3 ms | **45,5 ms** | 130,2 ms | **1,6×** | **2,9×** |
| agregação, 50M linhas | 114,7 ms | **89,8 ms** | 132,7 ms | **1,3×** | **1,5×** |
| Parquet filtro + `GROUP BY` 1k chaves, 5M linhas | 297,9 ms | **36,4 ms** | 39,5 ms | **8,2×** | **1,1×** |
| Parquet join 5M × 100k + agregação | 252,7 ms | **49,0 ms** | 64,9 ms | **5,2×** | **1,3×** |
| Parquet ordenação 5M, `LIMIT 10` | 242,4 ms | **11,8 ms** | 33,2 ms | **20,6×** | **2,8×** |
| escrita Parquet 5M linhas (Snappy) | 543,8 ms | **115,1 ms** | 339,7 ms | **4,7×** | **3,0×** |
| **Pico RSS (`VmHWM`, suíte completa)** | 2.397,8 MB | **276,0 MB** | 462,3 MB | **8,7× menos** | **1,7× menos** |

- Mais rápido em **14 das 14 consultas** frente a **ambos** Apache Spark 4.3.0
  (de 1,28× até 20,57×) e DuckDB 2.0.1 (**10 de 10** sobre `range()` e **4 de 4**
  sobre Parquet, de 1,08× até 4,20×), mesmo incluindo toda a ida e volta
  cliente-servidor do Spark Connect gRPC+Arrow.
- Consome **8,7× menos memória** que o Apache Spark 4.3.0 e **1,7× menos** que
  o DuckDB 2.0.1.
- Metodologia completa, matriz de validação (**655/655** testes Rust em 91
  suítes + MinIO, Ballista e diferenciais ao vivo contra Spark 4.3.0) e
  ressalvas: [compatibilidade e benchmarks](docs/pt/compatibilidade.md).

## Início rápido (Linux `x86_64` / `aarch64`)

### Instalar

**Opção 1 — Distribuição no estilo Apache Spark (`curl | bash` ou tarball):**

```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/develop/deploy/install.sh | bash
```

Instala em `~/.local/share/spark-rust` (`bin/`, `sbin/`, `conf/`,
`kubernetes/`, `docker/`, `python/spark_rust_rdd.py`) e cria links em
`~/.local/bin` para `spark-rust`, `spark-rust-master`, `spark-rust-worker` e
`spark-rust-connect`. Empacote localmente com `deploy/package.sh` ou compile do
código-fonte com `deploy/install.sh --from-source`.

**Opção 2 — Pacote Python (`pip install spark-rust`, no estilo `pip install pyspark`):**

```bash
deploy/build-wheel.sh
pip install dist/spark_rust-1.0.0-py3-none-manylinux_*_x86_64.whl
```

**Opção 3 — Imagem Docker multi-arch publicada (`linux/amd64` + `linux/arm64`, GHCR):**

```bash
docker pull ghcr.io/ailake-io/spark-rust:1.0.0
docker run --rm -p 15002:15002 -e SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
  ghcr.io/ailake-io/spark-rust:1.0.0 connect
```

Os três artefatos de distribuição (tarballs Linux, wheels Python e imagem
multi-arch `ghcr.io/ailake-io/spark-rust`) são gerados e publicados
automaticamente pelo workflow `.github/workflows/release.yml` em tags `v*`.
Os tarballs pré-compilados e wheels PEP 600 (`manylinux_2_39_<arch>`) requerem
Linux com `glibc >= 2.39` (ex.: Ubuntu 24.04+, Debian 13+, Fedora 40+); em
distribuições Linux mais antigas, utilize a imagem Docker ou
`deploy/install.sh --from-source`.

### Rodar nos 3 modos de implantação do Spark

1. **Single-node (`local`)** — processo único, sem cluster:
   ```bash
   spark-rust start-connect-server               # Spark Connect em 127.0.0.1:15002
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="local", rdd=True)
   ```

2. **Cluster Standalone distribuído (`master` + `worker`s)** — 1 ou várias máquinas:
   ```bash
   spark-rust start-all                          # master local (:7077, UI :8080) + worker + Connect
   spark-rust status
   spark-rust stop-all
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="standalone", workers=2)   # cluster local gerenciado
   # ou conectar a um cluster multi-máquina:
   # spark = spark_rust.connect("sc://10.0.0.3:15002/;use_ssl=true;token=...")
   ```

3. **Kubernetes (`k8s`)** — Deployment + StatefulSet de workers (ou Docker Compose):
   ```bash
   spark-rust k8s deploy --workers 4 --image ghcr.io/ailake-io/spark-rust:v1.0.0
   spark-rust k8s status
   spark-rust k8s port-forward                   # Connect :15002 + UI web :8080
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="k8s", namespace="default")
   ```
   *(Alternativa Docker Compose: `deploy/docker/build.sh && SPARK_RUST_TOKEN=... docker compose -f deploy/docker/compose.yaml up`.)*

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

## Próximos passos (`v1.1+`)

- **Leitura distribuída de texto remoto nos workers**: adicionar um nó de scan
  serializável DataFusion/Ballista (`SparkRemoteTextExec`) para que arquivos de
  texto em modo linha em object storage (`s3://`, `gs://`, `abfss://`,
  `oci://`) sejam lidos diretamente nos workers do cluster em paralelo, sem
  passar pelo driver.
- **Treinamento distribuído para estimadores secundários de MLlib**: estender o
  treinamento em streaming paralelo por partição (já presente em
  `LinearRegression` com `weightCol`, `KMeans` e `NaiveBayes`) para estimadores
  de 1 passada (`StandardScaler`, `MinMaxScaler`, `MaxAbsScaler`, `PCA`,
  `StringIndexer`, `Imputer`, `CountVectorizer`, `IDF`), modelos iterativos
  L-BFGS/IRLS (`LogisticRegression`, `LinearSVC`, `GeneralizedLinearRegression`)
  e estimadores de árvores/ALS/LDA.
- **Runtime contínuo dedicado para triggers `Continuous` e `RealTime`**:
  implementar tarefas de longa duração por partição com checkpoint assíncrono
  por barreiras de época (e conector Kafka nativo) para execução contínua real
  além do loop atual de microbatch.
