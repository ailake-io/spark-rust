# Arquitetura de um Motor Apache Spark em Rust (Sem JVM + Plugin Opcional)

Este documento consolida o blueprint técnico para construir um ecossistema compatível com o **Apache Spark** escrito em **Rust puro**, eliminando a dependência da JVM no núcleo de execução e mantendo uma **ponte externa opcional (out-of-process)** apenas para artefatos legados dependentes de bytecode `.jar`.

---

## 1. Visão Geral e Princípios de Design

No Apache Spark clássico, quase todo o sistema roda na JVM (Driver, Catalyst, `DAGScheduler`, Executors, Spark UI e conectores). Para remover a JVM sem obrigar os usuários a reescreverem seus pipelines de dados, a arquitetura apoia-se em quatro pilares:

1. **Compatibilidade via Spark Connect e APIs Nativas:** Clientes PySpark (`pyspark-client`), Spark SQL e clientes nativos em Rust comunicam-se via gRPC/Protobuf (`sc://`), sem precisar de Java instalado no cliente ou no cluster.
2. **Núcleo 100% Rust Soberano:** Planejamento, otimização, execução vetorizada (Apache Arrow / DataFusion), shuffle distribuído (Arrow Flight), streaming com estado (RocksDB), RDD nativo e Spark UI rodam inteiramente em binários Rust estáticos.
3. **Zero JNI e Isolamento Total:** O código do motor Rust nunca importa `libjvm` nem conhece tipos Java. Qualquer integração com `.jar` legado ocorre via um **SPI (Service Provider Interface)** agnóstico baseado em **Apache Arrow Flight** (rede) e **Arrow IPC sobre Unix Domain Socket** (sidecar local).
4. **Protocolos Abertos em Rust:** Tudo que possui protocolo de rede documentado ou formato aberto (Parquet, Iceberg, Delta Lake, ORC, Avro, Hive Metastore via Thrift, HDFS nativo, Kafka, ADBC) é implementado nativamente em Rust.

---

## 2. Arquitetura Ponta a Ponta (Nó Único e Distribuído)

### 2.1. Topologia de Componentes

```text
+-----------------------------------------------------------------------+
| Clientes (PySpark Connect / SQL / Rust SDK / Shim PySpark RDD)        |
+-----------------------------------+-----------------------------------+
                                    | gRPC / Protobuf (Porta 15002)
                                    v
+-----------------------------------------------------------------------+
| COORDINATOR (Driver 100% Rust)                                        |
|  - SparkConnectService & RddService (Tonic gRPC)                      |
|  - SessionManager (DashMap<(user_id, session_id), SessionContext>)    |
|  - Parser Spark SQL + Catalyst Semântico + CBO                        |
|  - DagScheduler + Adaptive Query Execution (AQE)                      |
|  - Spark UI & Event Log Server (Axum + OpenTelemetry)                 |
+---------+---------------------------------------+---------------------+
          | Despacho de Tarefas (gRPC 50050)      | Metadados (SPI)
          v                                       v
+-----------------------------------+   +-------------------------------+
| WORKERS (100% Rust - Pods K8s)    |   | PLUGINS EXTERNOS (Opcionais)  |
|  - Executor DataFusion (Arrow)    |   |  - Python Worker Pool (IPC)   |
|  - ShuffleWriterExec / ReaderExec |   |  - WASM Runtime (Wasmtime)    |
|  - Arrow Flight Server (50052)    |<->|  - JVM Bridge Sidecar/Gateway |
|  - BlockManager (Memória + NVMe)  |   |    (Apenas JARs/JDBC fechados)|
|  - RocksDB State Store (Streaming)|   +-------------------------------+
+-----------------------------------+
```

### 2.2. Fluxo de Execução de uma Consulta

1. **Recepção gRPC (`SparkConnectService`):** O Coordinator recebe `ExecutePlanRequest` ou `AnalyzePlanRequest` na porta `15002`.
2. **Isolamento de Sessão:** O `SessionManager` recupera a `SessionContext` associada a `(user_id, session_id)`, preservando views temporárias, catálogo e `spark.conf`.
3. **Tradução Lógica (`Relation` -> `LogicalPlan`):** A árvore Protobuf do Spark Connect é traduzida recursivamente para `LogicalPlan` do DataFusion, aplicando regras semânticas do dialeto Spark SQL.
4. **Otimização e Corte de Estágios (Stage Cutting):** O plano físico (`ExecutionPlan`) é inspecionado de baixo para cima. Nas fronteiras de redistribuição (`RepartitionExec::Hash`, `CoalescePartitionsExec`, broadcast de `HashJoinExec`), a árvore é cortada inserindo `ShuffleWriterExec` no produtor e `ShuffleReaderExec` no consumidor.
5. **Escalonamento e AQE:** O `DagScheduler` despacha tarefas aos Workers via `datafusion-proto`. Entre estágios, o **AQE** lê o tamanho real das partições gravadas e reescreve o restante do DAG (coalesce dinâmico, conversão para broadcast join e tratamento de *skew join*).
6. **Shuffle em Arrow Flight:** Workers consumidores puxam partições dos produtores via `FlightClient::do_get(ShuffleTicket)` diretamente por IP de Pod (Headless Service).
7. **Streaming de Resposta:** O Coordinator coleta o estágio final e transmite lotes `RecordBatch` codificados em Arrow IPC dentro de `ExecutePlanResponse`, encerrando com `ResultComplete`.

---

## 3. Mapa de Compatibilidade: 100% Rust vs. Plugin JVM

A linha de corte segue uma regra rígida: **se existe protocolo aberto ou formato documentado, vai para Rust; se depende de executar bytecode `.jar`, vai para o plugin JVM externo**.

| Subsistema / Recurso | Onde Fica | Base Técnica / Crates | Observações de Engenharia |
| :--- | :--- | :--- | :--- |
| **Motor Colunar (Tungsten)** | **100% Rust** | `datafusion`, `arrow`, `parquet` | Ajustar paridade semântica: modo ANSI, `Decimal128/256`, arredondamento, `NaN` e fusos horários. |
| **Parser SQL e Catalyst** | **100% Rust** | `sqlparser` + analisador próprio | Suporte a crases, `LATERAL VIEW`, hints `/*+ BROADCAST */`, `plan_id` em self-joins e 400+ funções Spark. |
| **Core Distribuído e AQE** | **100% Rust** | `datafusion-proto`, `arrow-flight` | `DagScheduler`, execução especulativa, alocação dinâmica e reotimização AQE em runtime. |
| **Spark Connect & APIs** | **100% Rust** | `tonic`, `tonic-prost`, `prost` | RPCs `ExecutePlan`, `AnalyzePlan`, `Config`, `ReattachExecute`, `ReleaseExecute` e `Interrupt`. |
| **Structured Streaming** | **100% Rust** | `rdkafka`, `rust-rocksdb`, `object_store` | Micro-batch e modo contínuo, *watermarks* globais, WAL/Offset Log e checkpoints incrementais SST em S3/GCS. |
| **Lakehouse e Formatos** | **100% Rust** | `deltalake`, `iceberg-rust`, `orc-rust`, `apache-avro` | Leitura e escrita vetorizada nativa sem JARs. |
| **Catálogos e HDFS** | **100% Rust** | Cliente Thrift customizado, `hdfs-native` | Hive Metastore fala Apache Thrift sobre TCP; HDFS e Kerberos (GSSAPI) dispensam `hadoop-client.jar`. |
| **Bancos e Mensageria** | **100% Rust** | `adbc`, `tokio-postgres`, `mysql_async`, `tiberius`, `rdkafka` | Trait nativa `DataSourceV2` com leitura particionada em paralelo e pushdown de filtros/projeções. |
| **UDFs Modernas** | **100% Rust + Extensões** | Pool Python (Arrow IPC) + `wasmtime` | Pandas/Arrow UDFs zero-copy em Python; **WebAssembly** como substituto compilado e seguro para JARs. |
| **RDDs (Resilient Distributed Datasets)** | **100% Rust + Python** | Lineage + `BlockManager` + `cloudpickle` | RDD nativo em Rust (closures registradas em tabela estática / WASM) e RDD PySpark via worker pool Python. |
| **Spark UI & History Server** | **100% Rust** | `axum`, `opentelemetry` | Coleta `MetricsSet` do DataFusion, grava Event Log em Parquet/JSON e serve DAG e telemetria web. |
| **MLlib & GraphX** | **100% Rust** | `faer`, `ndarray`, `linfa`, `burn` | Comunicação coletiva (*AllReduce*) para modelos tabulares e motor Pregel distribuído sobre o shuffle Flight. |
| **UDFs/UDAFs em `.jar` (Java/Scala)** | **Plugin JVM** | `arrow-java` + gRPC/UDS | Executado fora do processo Rust em lotes vetorizados (`VectorSchemaRoot`). |
| **Drivers JDBC Proprietários Fechados** | **Plugin JVM** | `arrow-java` + Arrow Flight | Ex.: DB2, SAP, Teradata ou conectores Hive SerDe legados sem equivalente nativo. |
| **Governança SDK-Only Java (ex.: Ranger)** | **Plugin JVM** | gRPC Unary no Coordinator | Chamado apenas na fase de planejamento lógico; zero impacto no caminho de dados dos Workers. |

---

## 4. Suporte a RDDs Sem JVM

O modelo completo de RDD (grafo de linhagem, execução preguiçosa, particionamento, cache e recomputação em falhas) é suportado em três modalidades:

### 4.1. Estrutura Interna do RDD em Rust

* **Dependências Estreitas (`Dependency::Narrow`):** `map`, `filter`, `flatMap` são encadeados em *pipeline* sobre `Box<dyn Iterator<Item = T>>` na mesma tarefa, sem materializar dados intermediários.
* **Dependências Largas (`Dependency::Shuffle`):** `reduceByKey`, `groupByKey`, `repartition` cortam o grafo no `DagScheduler` e reutilizam a infraestrutura de shuffle via Arrow Flight.
* **Serialização de Closures sem ASLR:** Closures nativas em Rust usam macros que geram structs serializáveis para as variáveis capturadas e registram o ponteiro da função em uma tabela estática global (via seção de linker com `inventory`/`linkme`). Pela rede trafega apenas `(function_id, captured_bytes)`.
* **Interoperabilidade RDD <-> DataFrame:** `df.rdd()` itera sobre lotes `RecordBatch`; `rdd.to_df()` converte lotes de structs via `serde_arrow` diretamente para o otimizador do DataFusion.

### 4.2. RDDs em PySpark e WebAssembly

* **PySpark RDD:** Um pacote shim leve expõe `SparkContext` e `RDD` em Python, fundindo transformações estreitas em `PipelinedRDD` e enviando o DAG via extensão gRPC (`RddService`). Nos Workers Rust, um pool de processos Python persistentes executa funções serializadas com `cloudpickle` trocando lotes via Unix Domain Socket.
* **WASM RDD:** Jobs compilados para `.wasm` são enviados no plano e executados em sandbox nos Workers via `wasmtime`, processando lotes inteiros por chamada para amortizar o custo de fronteira.

---

## 5. Arquitetura do Plugin JVM Externo (SPI Agnóstico)

Para impedir que a JVM contamine o motor Rust, a integração obedece a uma fronteira estrita:

```text
+-----------------------------------+       Arrow IPC / Unix Socket (Sidecar)
| Worker / Coordinator (Rust)       | <=======================================> +-------------------------+
|  - Nenhuma dependência JNI/Java   |       ou Arrow Flight / TCP (Gateway)     | jvm-bridge (Processo)   |
|  - Enxerga apenas traits SPI:     |                                           |  - JDK + JARs legados   |
|     * ExternalDataSource          |                                           |  - arrow-java           |
|     * ExternalScalarUdf           |                                           |  - Flight / UDS Server  |
|     * ExternalCatalog             |                                           +-------------------------+
+-----------------------------------+
```

### Regras de Governança do Plugin JVM

1. **Desligado por padrão (Opt-in):** Nenhuma sessão usa o plugin JVM a menos que explicitamente habilitado (`spark.rust.plugin.jvm.enabled = true`).
2. **Proibido no caminho quente de shuffle:** O plugin atua apenas nas bordas (leitura de fonte, escrita, UDF isolada ou catálogo). Joins, agregações e shuffles ocorrem exclusivamente nos Workers Rust.
3. **Isolamento de falhas e memória:** Um `OutOfMemoryError` ou crash em um driver JDBC derruba apenas o container sidecar/gateway, preservando o Worker Rust e seus shuffles ativos.
4. **Telemetria de Dívida JVM:** A Spark UI registra exatamente quais classes/JARs foram acionados e o tempo gasto na ponte, gerando um ranking para migração gradual para Rust ou WASM.

---

## 6. Estrutura do Monorepo Cargo e Stack de Crates

### 6.1. Organização do Repositório

```text
spark-rust/
├── Cargo.toml                     # Workspace 100% Rust (compila sem JDK instalado)
├── proto/
│   ├── spark/connect/             # .proto oficiais do Apache Spark Connect
│   └── internal/                  # Contratos Scheduler, Worker, Shuffle e SPI
├── crates/
│   ├── engine-core/               # DataFusion, parser Spark SQL, Catalyst, AQE e RDD
│   ├── engine-distributed/        # Coordinator, Worker, DagScheduler, Arrow Flight shuffle
│   ├── engine-streaming/          # Micro-batch, watermarks, RocksDB State Store, checkpoints
│   ├── engine-connectors/         # Parquet, Delta, Iceberg, HMS Thrift, HDFS, ADBC, Kafka
│   ├── engine-spi/                # Contratos gRPC/Arrow agnósticos para plugins externos
│   ├── engine-connect/            # Servidor Tonic Spark Connect + RddService
│   ├── engine-ml-graph/           # MLlib distribuído (AllReduce) e GraphX (Pregel)
│   └── engine-ui/                 # Coletor de métricas, Event Log e Spark UI (Axum)
└── plugins/                       # Builds independentes e opcionais
    ├── python-worker/             # Runtime Python (Pandas/Arrow UDFs e PipelinedRDD)
    ├── wasm-udf-sdk/              # SDK para compilar UDFs portáteis em .wasm
    └── jvm-bridge/                # Projeto Gradle/Maven separado -> imagem Docker própria
```

### 6.2. Principais Crates Rust por Camada

* **gRPC e Protobuf:** `tonic` (`0.14`), `tonic-prost`, `tonic-prost-build`, `prost`, `prost-types`
* **Motor de Consulta e Arrow:** `datafusion` (`56`), `datafusion-proto`, `arrow`, `arrow-ipc`, `arrow-flight`, `parquet`
* **Runtime e Concorrência:** `tokio`, `tokio-stream`, `futures`, `dashmap`, `uuid`, `bincode`
* **Alocação de Memória:** `tikv-jemallocator` (ou `mimalloc`) para evitar retenção e fragmentação com buffers Arrow
* **Storage e Lakehouse:** `object_store`, `deltalake`, `iceberg-rust`, `hdfs-native`
* **Streaming e Estado:** `rdkafka`, `rust-rocksdb`
* **Plugins e Extensibilidade:** `wasmtime`, `pyo3`
* **Observabilidade e UI:** `axum`, `tracing`, `tracing-subscriber`, `opentelemetry`, `thiserror`

---

## 7. Operação e Boas Práticas no Kubernetes

* **Endereçamento Direto de Pods:** Workers são expostos via **Headless Service** (`clusterIP: None`) e registram seu `status.podIP` (Downward API) no Coordinator, permitindo que o `ShuffleReaderExec` abra conexões `Arrow Flight` diretamente ao Pod produtor sem passar por balanceadores.
* **Controle Estrito de RAM e Spill:** Containers Worker rodam com `requests.memory == limits.memory` (QoS `Guaranteed`). O `RuntimeEnv` do DataFusion é configurado com `FairSpillPool` limitado a **70%–75% da RAM do Pod**, despejando excessos de sorts/joins e blocos de shuffle para um volume `emptyDir` em disco NVMe local.
* **Decommissioning Gracioso:** Ao receber `SIGTERM` (autoscaling via KEDA ou nós Spot), o Worker entra em modo `DrainWorker`, recusando novas tarefas mas mantendo o `FlightService` ativo até os estágios dependentes concluírem a leitura do shuffle.

---

## 8. Roadmap de Implementação em Fases

1. **Fase 1 — Núcleo SQL + Spark Connect Distribuído:** Servidor Tonic Spark Connect, tradutor `Relation`/`Expression` para DataFusion, `DagScheduler` pull-based, shuffle via Arrow Flight, leitura/escrita Parquet/Delta/Iceberg e **oráculo de testes diferenciais** no CI comparando resultados linha a linha contra o Apache Spark oficial.
2. **Fase 2 — Paridade Catalyst, AQE e Spark UI:** Cobertura das 400+ funções Spark SQL, modo ANSI, AQE (coalesce, broadcast dinâmico, skew join), Hive Metastore nativo (Thrift), spill-to-disk endurecido e Spark UI + Event Log.
3. **Fase 3 — SPI de Plugins, UDFs e Conectores:** Implementação do `engine-spi`, pool de workers Python (Arrow UDFs e `PipelinedRDD`), runtime WASM, conectores nativos (ADBC, Postgres/MySQL/MSSQL, Kafka, HDFS) e o `jvm-bridge` externo para JARs/JDBC legados.
4. **Fase 4 — Structured Streaming:** Motor de micro-batch, *watermarks* globais, janelas de *event-time*, State Store particionado em `rust-rocksdb` com snapshots incrementais em object storage e sinks *exactly-once*.
5. **Fase 5 — MLlib e GraphX:** Camada de comunicação coletiva (*AllReduce*) entre Workers para treinamento distribuído (GBDT, regressão, clustering, ALS) e runtime Pregel distribuído sobre o shuffle de Arrow Flight.