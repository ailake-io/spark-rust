**Português** | [English](README.md)

# spark-rust `v1.0.0`

[![Release](https://img.shields.io/github/v/release/ailake-io/spark-rust)](https://github.com/ailake-io/spark-rust/releases/tag/v1.0.0)
[![CI (Linux)](https://github.com/ailake-io/spark-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ailake-io/spark-rust/actions/workflows/ci.yml)
[![Plataforma](https://img.shields.io/badge/plataforma-Linux%20x86__64%20%7C%20aarch64-blue)](#início-rápido-linux-x86_64--aarch64)
[![Licença](https://img.shields.io/badge/licen%C3%A7a-Apache--2.0-green)](#licença)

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
| `GROUP BY` 1.000 chaves, 10M linhas | 219,7 ms | **41,9 ms** | 121,2 ms | **5,2×** | **2,9×** |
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
- Metodologia completa, script reproduzível ([`tools/bench/run_benchmark.py`](tools/bench/run_benchmark.py) / [`tools/bench/run.sh`](tools/bench/run.sh)), matriz de validação (**655/655** testes Rust em 91
  suítes + MinIO, Ballista e diferenciais ao vivo contra Spark 4.3.0) e
  ressalvas: [compatibilidade e benchmarks](docs/pt/compatibilidade.md).

## Início rápido (Linux `x86_64` / `aarch64`)

### 1. Instalar o servidor

**Opção 1 — Distribuição no estilo Apache Spark (`curl | bash` ou tarball):**

```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/main/deploy/install.sh | bash
```

Baixa a [release v1.0.0](https://github.com/ailake-io/spark-rust/releases/tag/v1.0.0)
com validação SHA-256, instala em `~/.local/share/spark-rust` (`bin/`, `sbin/`,
`conf/`, `kubernetes/`, `docker/`, `python/spark_rust_rdd.py`) e cria links em
`~/.local/bin` para `spark-rust`, `spark-rust-master`, `spark-rust-worker` e
`spark-rust-connect` (garanta `~/.local/bin` no seu `PATH`). Para remover,
execute `deploy/install.sh --uninstall`.

**Opção 2 — Pacote Python (`pip install`, no estilo `pip install pyspark`):**

```bash
pip install "pyspark[connect]>=4.0.0,<4.4.0" pyarrow pandas cloudpickle
pip install "https://github.com/ailake-io/spark-rust/releases/download/v1.0.0/spark_rust-1.0.0-py3-none-manylinux_2_39_$(uname -m).whl"
```

*(A partir de um clone local, você também pode gerar o wheel com `deploy/build-wheel.sh`.)*

**Opção 3 — Imagem Docker multi-arch publicada (`linux/amd64` + `linux/arm64`, GHCR):**

```bash
docker pull ghcr.io/ailake-io/spark-rust:1.0.0
docker run --rm -p 15002:15002 -e SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
  ghcr.io/ailake-io/spark-rust:1.0.0 connect
```

**Opção 4 — Compilar do código-fonte** (Rust stable + compilador C, sem JDK):

```bash
git clone https://github.com/ailake-io/spark-rust.git
cd spark-rust
cargo build --release -p spark-rust     # ou: deploy/install.sh --from-source
```

> **Compatibilidade Linux:** Os tarballs pré-compilados e wheels PEP 600
> (`manylinux_2_39_<arch>`) requerem Linux com `glibc >= 2.39` (Ubuntu 24.04+,
> Debian 13+, Fedora 40+). Em distribuições Linux mais antigas, utilize a
> imagem Docker ou `deploy/install.sh --from-source`.

### 2. Instalar o cliente Spark Connect 4.x

Qualquer cliente Spark Connect 4.x funciona (PySpark, `pyspark-client`, Scala/Java):

```bash
pip install "pyspark[connect]>=4.0.0,<4.4.0" pyarrow pandas cloudpickle
```

Sempre finalize scripts Python com `spark.stop()` para evitar travamento no
encerramento do gRPC em versões recentes de Python/grpcio.

### 3. Rodar nos 3 modos de implantação do Spark

1. **Single-node (`local`)** — processo único, sem cluster:
   ```bash
   spark-rust start-connect-server               # Spark Connect em 127.0.0.1:15002
   spark-rust stop-connect-server
   ```
   ```python
   # Com o pacote Python spark-rust (sobe Connect local + suporte a RDD automaticamente):
   import spark_rust
   spark = spark_rust.connect(mode="local", rdd=True)
   spark.sql("SELECT 40 + 2 AS resposta").show()
   spark.stop()
   ```

2. **Cluster Standalone distribuído (`master` + `worker`s)** — 1 ou várias máquinas:
   ```bash
   # Cluster local completo (master :7077, UI web :8080, worker, Connect :15002):
   spark-rust start-all
   spark-rust status
   spark-rust stop-all

   # Cluster em múltiplas máquinas:
   # Nó 1 (master):
   SPARK_RUST_MASTER_ADVERTISE_HOST=10.0.0.1 spark-rust start-master --host 0.0.0.0
   # Nós 2..N (workers):
   spark-rust start-worker 10.0.0.1:7077 --bind 0.0.0.0
   # Gateway Connect:
   SPARK_RUST_MASTER=sr://10.0.0.1:7077 SPARK_RUST_CONNECT_ADDR=0.0.0.0:15002 \
     spark-rust start-connect-server
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="standalone", workers=2)   # cluster local gerenciado
   # ou conectar a um cluster remoto:
   # spark = spark_rust.connect("sc://10.0.0.3:15002/;use_ssl=true;token=...")
   ```

3. **Kubernetes (`k8s`)** — Deployment + StatefulSet de workers (ou Docker Compose):
   ```bash
   spark-rust k8s deploy --workers 4 --image ghcr.io/ailake-io/spark-rust:1.0.0
   spark-rust k8s scale 6
   spark-rust k8s status
   spark-rust k8s port-forward                   # Connect :15002 + UI web :8080
   spark-rust k8s delete
   ```
   ```python
   import spark_rust
   spark = spark_rust.connect(mode="k8s", namespace="default")
   ```
   *(Alternativa Docker Compose com master + 2 workers + Connect + S3 SeaweedFS — sem build local:
   `SPARK_RUST_TOKEN=$(openssl rand -hex 24) docker compose -f deploy/docker/compose.yaml up`.)*

### 4. Uso no dia a dia (Storage, Lakehouse, AI-Lake, UDFs e Segurança)

- **Object storage (`s3://`, `gs://`, `abfss://`, `oci://`)**: configure as
  variáveis padrão em todos os nós — sem JARs Hadoop:
  ```bash
  export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=us-east-1
  # Opcional para MinIO / SeaweedFS / endpoints S3 compatíveis:
  export AWS_ENDPOINT=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
  # GCS / Azure: GOOGLE_SERVICE_ACCOUNT=/caminho/key.json ou AZURE_STORAGE_ACCOUNT_NAME + AZURE_STORAGE_ACCOUNT_KEY
  ```
- **Delta Lake, Iceberg e busca vetorial AI-Lake**:
  ```python
  df.write.format("delta").mode("overwrite").save("s3://bucket/pedidos_delta")
  spark.read.format("iceberg").load("s3://bucket/pedidos_iceberg").show()

  # AI-Lake Parquet vetorial + índice HNSW/IVF-PQ embutido:
  docs_df.write.format("ailake").option("embeddingColumn", "vec").option("metric", "cosine").save("/data/docs.ailake")
  spark.sql("SELECT id, _score FROM ailake_search('/data/docs.ailake', array(0.1, 0.2, 0.3), 5)").show()
  ```
- **UDFs Python, `mapInPandas` e RDD**: aponte o servidor (e workers) para um
  Python com `pyarrow`, `pandas`, `cloudpickle` e `py4j`:
  ```bash
  export SPARK_RUST_PYTHON_EXECUTABLE=/caminho/venv/bin/python
  export SPARK_HOME=/caminho/spark-4.3.0        # opcional quando pyspark está no venv
  ```
- **Autenticação e TLS**:
  - `SPARK_RUST_TOKEN` — bearer token para proteger o Connect (`:15002`) e a UI/API (`:8080`).
  - `SPARK_RUST_TLS_CERT` / `SPARK_RUST_TLS_KEY` — ativa TLS no Connect (`sc://host:15002/;use_ssl=true;token=...`).
  - `SPARK_RUST_CLUSTER_SECRET` — chave HMAC para `mapInPandas` distribuído em clusters multi-nó.
  - Lista completa de variáveis de ambiente, HA e TLS: [guia de implantação](docs/pt/implantacao.md).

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
  as 20 collations/locales auditadas, `UNICODE_AI COUNT(DISTINCT)` (`28/28`) e
  as 14 expressões coincidem com o Spark 4.3.0, podendo haver nuances pontuais
  de versão de tabelas ICU fora da matriz auditada
  ([detalhes](docs/pt/compatibilidade.md)).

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

## Licença

Licenciado sob a **Apache License, Version 2.0**.
