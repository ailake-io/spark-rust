# Databricks no spark-rust: Unity Catalog, Lakeflow e Lakeflow Connect

Documento de implementação (roadmap técnico) para trazer ao `spark-rust`
as três superfícies do Databricks mais próximas do nosso engine:

1. **Unity Catalog (UC)** — catálogo governado de dados e IA:
   namespace de três níveis (`catalog.schema.tabela`), privilégios,
   external locations, volumes, linhagem/auditoria.
2. **Lakeflow** — pipelines declarativos de ETL/streaming
   (antigo Delta Live Tables): tabelas de streaming e views
   materializadas definidas por SQL/Python, expectations de qualidade,
   CDC (`APPLY CHANGES`), agendamento/triggers e checkpointing.
3. **Lakeflow Connect** — ingestão gerenciada de fontes externas
   (bancos relacionais via CDC, sistemas SaaS/arquivos) para tabelas
   e volumes Unity Catalog, com estado incremental gerenciado.

Este documento é o plano de implementação. Nada aqui está implementado
ainda; as seções mapeiam cada recurso para peças que **já existem** no
engine e definem o trabalho novo, faseado, com critérios de aceite.

## 1. Ponto de partida no spark-rust

| Peça existente | Onde | Relevância |
|---|---|---|
| Catálogo de sessão (`SessionCatalog`, warehouse local, `USE`, bancos) | `crates/engine-connect/src/catalog.rs` | Base do namespace UC: hoje é 1 nível (`db.tabela`) em disco local |
| Nomes em 3 níveis em resolução de tabelas | `parse_table_identifier` (catálogo/banco/tabela) | Já aceita `spark_catalog.db.tabela`; falta o catálogo ser UC |
| Writers Delta (append/overwrite atômico) | `crates/engine-sql/src/spark_delta.rs` | Formato das managed tables UC e dos alvos de pipeline |
| Leitura/escrita Iceberg e AiLake | `spark_iceberg.rs`, `spark_ailake.rs` | External locations e formatos abertos no UC |
| Servidor/Cliente Spark Connect | `crates/engine-connect` (`server.rs`, `lib.rs`) | Canal de comandos UC (DDL), pipelines e ingestão |
| Workers Python (UDFs) | `crates/engine-connect/src/python_udf.rs` | Execução de código Python de pipelines fora do JVM |
| Sessões e configs (`spark.sql.warehouse.dir` etc.) | `NativeSession`/`SparkSessionOptions` | Configuração de metastore/endpoint |

## 2. Unity Catalog

### 2.1 Modelo
- Namespace `catalogo_a` (metastore) → `esquema` → `tabela|view|volume|
  função|modelo`.
- Objetos gerenciados têm dados no **storage do Databricks**
  (external locations ligadas a buckets ADLS/GCS/S3); objetos externos
  apontam para paths existentes.
- Privilégios por securable: `USE CATALOG`, `USE SCHEMA`, `SELECT`,
  `MODIFY`, `CREATE TABLE/VIEW/VOLUME/EXTERNAL_LOCATION`, `APPLY TAG`,
  com herança (ownership, grants em schema cobrem tabelas).
- Linhagem e auditoria: cada leitura/escrita gera eventos ligando
  tabelas de origem/destino (relevante para pipelines §3).

### 2.2 Implementação no spark-rust
1. **Provider de catálogo UC** (`crates/engine-connect/src/unity_catalog.rs`):
   cliente REST para a API do Unity Catalog
   (`/api/2.1/unity-catalog/catalogs|schemas|tables|volumes|external-locations`,
   list/get/create/update/delete), autenticado por
   `DATABRICKS_HOST` + `DATABRICKS_TOKEN` (PAT ou OAuth M2M via
   `DATABRICKS_CLIENT_ID/SECRET`), com retries/backoff e paginação.
   O `SessionCatalog` atual vira fallback local quando nenhuma UC está
   configurada (`SPARK_RUST_CATALOG=uc` seleciona o provider).
2. **Resolução de nomes**: `catalogo.esquema.tabela` resolve no
   provider UC; `USE CATALOG x` / `USE SCHEMA y` atualizam o estado da
   sessão (`current_catalog` novo ao lado do `current_database`
   atual); tabelas sem qualificação usam catalog+schema correntes.
   `spark_catalog` continua sendo o catálogo local embutido.
3. **Tabelas gerenciadas**: `CREATE TABLE` sem `LOCATION` cria a tabela
   no metastore UC e um diretório Delta sob a external location do
   schema default (reusa `write_delta_table`); com `LOCATION`, vira
   tabela externa (metadados no UC, dados no path).
4. **Volumes**: `CREATE VOLUME` mapeia para um diretório local/remoto;
   acesso via funções SQL de caminho (`/Volumes/<catalog>/<schema>/<vol>/...`)
   resolvidas para o path físico/URI da external location — integração
   direta com os readers de arquivo existentes.
5. **Privilégios**: comandos `GRANT/REVOKE/DENY ... ON TABLE/SCHEMA/
   CATALOG` traduzidos para chamadas `permissions` da API UC; checagem
   no `execute_catalog_statement` antes de ler/escrever (negação →
   erro `PERMISSION_DENIED` com a mesma forma do Databricks).
   Modo inicial: enforcement apenas quando `SPARK_RUST_UC_ENFORCE=1`.
6. **External locations**: credenciais/storage roots do UC são
   resolvidas para URIs `s3://`, `gs://`, `abfss://` consumidas pelos
   writers Delta/Iceberg existentes (o acesso em si continua sendo dos
   readers nativos; credenciais de curta duração vêm da API UC).

### 2.3 Aceite
- `USE CATALOG/SCHEMA`, `SHOW CATALOGS/SCHEMAS/TABLES`, `DESCRIBE TABLE`
  funcionam contra um workspace UC (ou mock HTTP com a mesma spec).
- CREATE/INSERT/SELECT em managed table UC persiste Delta e relê igual.
- GRANT seguido de SELECT sem privilégio falha com permissão negada;
  com privilégio, passa.
- Testes de contrato contra servidor mock (sem rede) + teste live
  opcional atrás de variável de ambiente.

## 3. Lakeflow (pipelines declarativos)

### 3.1 Modelo
- **Datasets**: streaming tables (ST) e materialized views (MV)
  definidas por queries; dependências formam um DAG executado pelo
  engine de pipelines, não por jobs agendados avulsos.
- **Expectations**: regras de qualidade por linha
  (`@dlt.expect_or_drop`, `@dlt.expect_or_fail`, contadores) ligadas a
  cada dataset, com métricas persistidas.
- **CDC**: `APPLY CHANGES INTO tabela KEY(S) SEQUENCE BY col
  COLUMNS (...) STORED AS ..., EXCEPT (...) IGNORE NULL UPDATES ...`
  a partir de uma fonte (streaming table, Auto Loader ou Lakeflow
  Connect) — SCD Tipo 1/2 sobre Delta.
- **Execução**: trigger (`once`, `continuous`, cron), checkpointing de
  estado por update (offset/streaming state no metastore), provedores
  de linhagem automática query→tabelas, modo `preview` (amostra sem
 persistir alvo).

### 3.2 Implementação no spark-rust
1. **Definição de pipeline** (arquivo `pipeline` em Python, executado
   pelo nosso worker Python com um DSL mínimo
   `import lakeflow` espelhando `@dlt.table/@dlt.view/@dlt.expect*`):
   o DSL registra datasets (nome, query SQL, expectations, target no
   UC) num registry da sessão; `spark.pipelines.create` roda um loop
   local de updates:
   - resolve o DAG (ordem topológica sobre datasets referenciados),
   - para cada dataset executa a query com a entrada substituída
     pelos dados já materializados/estado atual (mesma técnica do
     `SQLTransformer.transform_sql`, `__THIS__` → relação fonte),
   - aplica expectations (drop conta violações; fail aborta o update),
   - grava o alvo como Delta no UC (append para ST com
     deduplicação por chave quando `KEY` presente; overwrite de MV
     a cada update completo).
2. **CDC (`APPLY CHANGES`)**: sobre a fonte CDC (arquivos com
   colunas `__sequence`, ou ingestão do Lakeflow Connect §4):
   merge por chave ordenado por `SEQUENCE BY` (apply_changes →
   `MERGE INTO` Delta equivalente já suportado pelo writer com
   tombstones; SCD2 via `SEQUENCE BY ... COLUMNS (...)` gerando
   `__start_at/__end_at`).
3. **Estado e checkpointing**: por update, gravar em
   `<pipeline_dir>/state/` o offset processado por fonte e a versão
   Delta do alvo; retomada idempotente (reprocessar do último
   offset confirmado). Isto espelha o modelo de checkpoint de
   streaming já usado pelos readers.
4. **Agendamento**: `trigger="continuous"` = loop com poll configurável
   em fontes; `once` = um update e sai; cron = avaliador de próxima
   execução simples (5 campos) em thread do servidor Connect.
5. **Linhagem/eventos**: a cada update, anexar um evento JSON por
   dataset (reads/writes, contadores de expectation) em
   `<pipeline_dir>/events/` no schema de linhagem do UC §2.

### 3.3 Aceite
- Pipeline de 2 datasets (ST → MV com expect_or_drop) roda `once`:
  linhas violando a expectation são dropadas e contadas; MV reflete
  a ST materializada.
- `APPLY CHANGES` com updates/deletes fora de ordem produz a tabela
  alvo correta (SCD1) e, com `SEQUENCE BY`, SCD2 com vigências.
- Reexecução do mesmo update não duplica linhas (idempotência por
  offset).

## 4. Lakeflow Connect (ingestão gerenciada)

### 4.1 Modelo
- **Conectores gerenciados**: bancos relacionais (Postgres, MySQL,
  SQL Server, Oracle, Snowflake etc.) via JDBC/CDC nativo do
  Databricks, SaaS (Salesforce, Workday...) e **Object Storage
  ingestion** (arquivos de um storage account para volumes/tabelas).
- Cada pipeline de ingestão cria/atualiza **tabelas UC** com schema
  inferido, snapshot inicial completo + CDC incremental
  (watermark por tabela), landing em volumes quando a fonte é arquivo.
- Operação via UI/API: criar pipeline de ingestão, pausar/retomar,
  ver estado/erros por tabela.

### 4.2 Implementação no spark-rust
1. **Framework de conectores** (`crates/engine-connect/src/lakeflow_connect.rs`):
   trait `SourceConnector` com snapshot completo + leitura incremental
   por watermark (timestamp ou log sequence). Implementações:
   - **Object storage (MVP)**: pastas locais/S3/GCS/ABFSS via readers
     existentes (Parquet/JSON/CSV/Delta/Iceberg/AiLake), schema
     inferido na primeira leitura, arquivos novos detectados por
     listagem+hash — destino: volume UC (§2.2.4) ou tabela Delta.
   - **Bancos relacionais**: duas vias, nesta ordem —
     (a) JDBC via plugin JVM adiado (só onde não há driver nativo);
     (b) driver nativo quando existir crate puro-Rust (ex.: Postgres
     wire protocol) — nunca inventar driver próprio sem teste contra
     servidor real.
2. **Estado de ingestão**: por tabela-fonte, watermark e contadores
   em `<state_dir>` (JSON versionado, escrita atômica), retomada
   idempotente; snapshot inicial grava via writer Delta em append
   com `_spark_ste` (metadados de ingestão) para proveniência.
3. **CDC quando a fonte suporta**: leitura de log de mudanças
   (ex.: tabelas com colunas de auditoria `updated_at`+`id` como
   fallback de watermark genérico) materializada com o mesmo
   `APPLY CHANGES` do §3.2.2.
4. **Superfície de API**: comandos do servidor Connect
   (`CREATE INGESTION`, `PAUSE/RESUME`, `SHOW INGESTION STATUS`)
   espelhando a API de pipelines do Databricks, mapeados para o
   loop local de ingestão com thread por pipeline.

### 4.3 Aceite
- Ingestão de pasta com arquivos Parquet/JSON cria tabela UC com
  schema inferido; segundo run adiciona só arquivos novos.
- Fonte com watermark: segunda execução lê só linhas novas
  (verificado por contadores) e retoma do mesmo watermark após
  restart do servidor.
- Erro de credencial/configuração aparece como erro de pipeline com
  causa raiz, sem estado parcial silencioso.


## 5. Jobs (orquestração e agendamento)

### 5.1 Modelo
- **Job** = workflow com N **tasks** em DAG (`depends_on`), cada uma
  com tipo: `spark_python_task`, `sql_task`, `pipeline_task`
  (Lakeflow §3), `notebook_task` ou `spark_submit_task`.
- Cada task roda isolada (cluster dedicado/serverless no Databricks),
  com parâmetros (`base_parameters`, parâmetros nomeados por task),
  **timeout**, **max retries** com backoff, e timeout global do job.
- **Agendamento**: cron Quartz (`quartz_cron_expression` + timezone),
  ou trigger por evento (`continuous` para pipelines), ou sob demanda
  via API (`/api/2.2/jobs/run-now`).
- **Concorrência**: `max_concurrent_runs` (política `single`/`max`
  concorrentes), fila quando uma run já está ativa.
- **Notificações**: e-mail/webhook em eventos (`on_success/on_failure/
  on_duration_warning`), com threshold de duração.
- **Histórico**: cada run gera registro com tasks, tentativas,
  duração e estado terminal (`SUCCESS/FAILED/SKIPPED/TIMEDOUT`),
  consultável pela API de runs.

### 5.2 Implementação no spark-rust
1. **Modelo de job** (`crates/engine-connect/src/jobs.rs`):
   structs `JobDefinition { name, tasks, schedule, parameters,
   max_concurrent_runs, timeout_seconds, tags }` e
   `TaskDefinition { task_key, depends_on, kind, parameters,
   timeout_seconds, max_retries }`, serializáveis (JSON versionado
   em `<jobs_dir>/<job_id>/definition.json`), espelhando os campos
   da API Jobs 2.2 do Databricks relevantes à execução local.
2. **Scheduler**: thread dedicada no servidor Connect com relógio
   monotônico + parser cron de 5 campos (minuto hora dia mês
   dia-da-semana) com timezone da sessão; a cada tick, jobs vencidos
   entram na fila respeitando `max_concurrent_runs` (política
   `single`: vencimento durante run ativa marca `SKIPPED` com evento
   registrado, como no Databricks).
3. **Executor de tasks** (por tipo, reusa o engine existente):
   - `sql_task`: executa a query via `NativeSession::sql` (com
     `{{job.parameters.*}}` substituídos pelos parâmetros efetivos);
   - `spark_python_task`: roda o script via worker Python com os
     parâmetros como argv/`dbutils`-equivalente mínimo
     (`spark_connect` apontando para o próprio servidor);
   - `pipeline_task`: dispara update do pipeline Lakeflow (§3) e
     aguarda o estado terminal do update;
   - `notebook_task`: **não suportado** inicialmente (erro claro de
     configuração), pois notebooks exigem o runtime Databricks.
4. **Retries/timeout**: cada task com `max_retries` e backoff
   exponencial (base 10s, teto 5min, jitter determinístico por
   run-id); timeout por task via `tokio::time::timeout` com cancelamento
   do future (workers Python recebem SIGTERM no mesmo caminho).
5. **Estado e histórico**: runs gravados como linhas Delta/JSON em
   `<jobs_dir>/runs.jsonl` (append atômico por run) com
   `(job_id, run_id, task_key, attempt, state, started_at,
   finished_at, error)` — base para `SHOW JOB RUNS`-equivalente via
   comandos do servidor Connect (`GET_JOB_RUNS`/`CANCEL_JOB_RUN`).
6. **Notificações**: hooks opcionais por job (`on_failure` webhook
   URL via HTTP do stdlib — cliente HTTP mínimo com `ureq` se
   adicionado como dependência, senão apenas log estruturado na
   Fase 1).

### 5.3 Aceite
- Job com 3 tasks em cadeia (sql → python → sql) agendado por cron
  `* * * * *` produz 3 runs com histórico completo em 3 minutos.
- Task que falha 2 vezes e passa na 3ª termina `SUCCESS` com
  `attempts=3` registrados; task que estoura timeout termina
  `TIMEDOUT` sem afetar dependentes marcadas `SKIPPED`.
- `max_concurrent_runs=1`: segundo disparo no mesmo minuto é
  registrado como `SKIPPED (concurrent)`, nunca executa em paralelo.
- Cancelamento via API interrompe a task em execução (worker Python
  recebe SIGTERM) e marca a run `CANCELED`.

## 6. Fases de entrega

| Fase | Escopo | Critério |
|---|---|---|
| 0 | Doc + provider UC somente-leitura (list/get) atrás de mock | SHOW/DESCRIBE via UC mock |
| 1 | UC escrita: managed/external tables, volumes, USE, grants básicos | CREATE+INSERT+SELECT em UC mock; negação sem privilégio |
| 2 | Lakeflow `once`: ST/MV, expectations, APPLY CHANGES SCD1 | Pipeline de exemplo ponta-a-ponta local |
| 3 | Lakeflow Connect: object storage + 1 conector relacional watermark | Ingestão incremental idempotente |
| 4 | Contínuo/cron, SCD2, linhagem, enforcement de privilégios default-on | Updates contínuos e auditoria em teste live/manual |
| 5 | Jobs: scheduler, retries/timeouts, histórico de runs (§5) | Job agendado de 3 tasks roda sozinho com retries observáveis |

## 7. Riscos e decisões em aberto

- **API UC real vs. mock**: specs públicas da API UC mudam entre
  versões do Databricks; fixar a versão da API no cliente e testar
  contrato contra workspace real antes do release.
- **Credenciais de storage**: external locations com credenciais de
  curta duração exigem refresh; desenhar cache com TTL desde o dia 1.
- **CDC relacional sem driver nativo**: pode cair no plugin JVM
  (adiado por design) — a doc assume object storage primeiro.
- **Semantics de expectation/CDC do Databricks** são documentadas
  publicamente, mas detalhes finos (ex.: comportamento de
  `IGNORE NULL UPDATES`, ordenação de updates empatados) devem ser
  pinados com testes contra workspace real quando disponível.
- Este documento não altera o roadmap do plugin JVM: JDBC/CDC
  nativo-relacional permanece candidato natural a ele.
