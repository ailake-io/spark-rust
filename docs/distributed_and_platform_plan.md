# Plano: execução distribuída, instalação e plataforma (Databricks-like)

Objetivo: o `spark-rust` roda em cluster com as mesmas capacidades do
Spark 4.3.0 distribuído, **sem YARN, sem Hadoop e sem JVM obrigatória**,
e oferece a camada de plataforma descrita em
[databricks_lakeflow_unity_catalog.md](databricks_lakeflow_unity_catalog.md)
(Unity Catalog, Lakeflow, Lakeflow Connect, Jobs).

Pré-requisito: suíte do workspace sem falhas.

## 1. Paridade com o Spark 4.3.0 distribuído

| Spark 4.3.0 | Substituto no spark-rust |
|---|---|
| Standalone master/worker (`start-master.sh`, `start-worker.sh`, `decommission-worker.sh`) | `spark-rust master` / `spark-rust worker --master sr://host:7077`, decommission gracioso |
| YARN | Fora de escopo (Kubernetes + standalone cobrem) |
| Kubernetes (`spark-kubernetes`, dockerfiles) | Imagens Docker + Helm chart; executores como pods |
| Shuffle entre nós / external shuffle service | Arrow Flight entre executores (Ballista 56, mesmo DataFusion 56) |
| Re-execução de task/stage, speculation, alocação dinâmica | Scheduler Ballista (retry de task); alocação dinâmica via K8s |
| `spark-submit` (client/cluster) | `spark-rust submit` para Python/SQL/JAR (JAR via plugin JVM) |
| Spark Connect server | Servidor atual vira driver: planeja local (rewrites/analyzer Spark) e envia estágios ao scheduler |
| History server / UI | Eventos de job em JSON + endpoint HTTP de status (fase posterior) |
| HDFS | `object_store`: S3/MinIO/GCS/ABFS/local; `hdfs://` opcional via crate nativo |
| Hive Metastore | Catálogo local atual + Unity Catalog (§3) |
| Kerberos | TLS + token/OAuth no Connect e entre nós |

Regra-chave: executores registram **as mesmas UDFs/regras do
`NativeSession`**; plano serializado resolve funções Spark por nome.
Aceite: auditorias spark_diff rodam em modo local e em cluster
(1 master + 2 workers) com resultados idênticos.

## 2. Instalação fácil

1. Binário único `spark-rust` com subcomandos (`connect`, `sql`,
   `master`, `worker`, `submit`, `pipelines`, `jobs`).
2. `install.sh`: baixa release (x86_64/aarch64, musl estático), cria
   unit systemd opcional.
3. Docker: imagem slim do motor + imagem opcional do sidecar JVM.
4. `docker compose`: master + N workers + MinIO + Unity Catalog OSS.
5. Helm chart para Kubernetes.
6. `docs/en/deployment.md`: portas, variáveis, segurança (Connect sem auth não
   deve ser exposto fora de rede privada).

## 3. Plataforma (do doc Databricks)

- **Unity Catalog**: cliente REST compatível com UC OSS e Databricks
  (`/api/2.1/unity-catalog/...`), `catalog.schema.tabela`, managed/
  external tables Delta, volumes `/Volumes/...`, GRANT/REVOKE,
  external locations → URIs `object_store`. Em cluster, o catálogo é
  compartilhado por driver e executores.
- **Lakeflow / Declarative Pipelines**: alinhar com o `spark-pipelines`
  open source do Spark 4.3.0 (mesma CLI/spec), mais expectations,
  `APPLY CHANGES` SCD1/SCD2, checkpoint/offsets, trigger once/
  continuous/cron. Atualizações rodam no cluster.
- **Lakeflow Connect**: conectores object storage (MVP) e relacionais
  por watermark; JDBC via plugin JVM só sem driver nativo.
- **Jobs**: DAG de tasks (sql/python/pipeline/submit), cron, retries,
  timeouts, `max_concurrent_runs`, histórico de runs. O scheduler de
  jobs vive no master do cluster.

## 3.1 Interface web (equivalente à Spark UI, porta 8080 do master)

Página servida pelo próprio master (`http://<master>:8080`), visual
moderno, sem build JS separado (HTML/CSS/JS embutidos no binário):
- **Cluster**: workers (vivos/decommission), cores, memória, uso.
- **Aplicações/sessões Connect** e **queries**: estado, duração,
  plano/estágios/tasks, linhas e bytes de shuffle, erros.
- **Jobs agendados** (§5 do doc Databricks): próximas execuções, histórico
  de runs, retries, botões run-now/cancelar.
- **Pipelines** (Lakeflow): DAG de datasets, expectations, último update.
- **Unity Catalog**: navegador catálogo → schema → tabela/volume, schema,
  grants, linhagem.
- API JSON pública por trás de cada tela (mesma usada pela UI).

## 4. Ordem de entrega

| Fase | Escopo | Aceite |
|---|---|---|
| A | Zerar falhas da suíte | `cargo test --workspace` verde |
| B | Cluster: master/worker Ballista com UDFs Spark; Connect como driver | spark_diff local == cluster |
| C | Storage `object_store` (S3/MinIO) em driver e executores | read/write S3 em cluster |
| D | Instalação: binário único, install.sh, Docker, compose | `docker compose up` + PySpark conecta |
| E | Unity Catalog fases 0–1 | SHOW/CREATE/GRANT contra UC OSS |
| F | Declarative Pipelines/Lakeflow (paridade `spark-pipelines`) | pipeline exemplo em cluster |
| G | Jobs + Lakeflow Connect | job cron de 3 tasks com retries |
| UI | Interface web no master: cluster/queries (com B), depois Jobs/Pipelines/UC conforme E–G | telas com dados reais em teste e2e |
| H | Kubernetes (Helm), TLS/auth, decommission, history/status | cluster K8s e2e |
| I | Plugin JVM (sidecar auto-start, reflect, JARs) em cada worker | UDF Java em cluster |
