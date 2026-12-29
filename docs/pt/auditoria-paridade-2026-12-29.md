# Auditoria de paridade com Spark 4.3.0 — 29/12/2026

Base revisada: `develop`, commit `472730d`. A regressão consolidada registrada
na coordenação cobre `ff94e30` (373/373). Depois dela, `a865a10` mudou o writer
Parquet, a leitura Parquet local, o otimizador de agregações e o perfil de release.
O benchmark de 14 consultas cobre esse trabalho em modo local.

## Entregas reavaliadas

- Failover ganhou geração de lease, verificação antes da promoção de cada
  arquivo e criação exclusiva do marcador. Os sete testes do ledger passaram
  nesta revisão, incluindo recuperação, concorrência e S3 em memória.
- A rota `mapInPandas` usa os codecs Ballista e o divisor de partições. A
  coordenação registra execução em dois containers de worker e recuperação
  após SIGKILL. GraphX registra execução em três containers e recuperação por
  checkpoint. Esta revisão reexecutou os testes unitários disponíveis.
- `cartesian` distribui os dados sem coletar as linhas de origem no driver.
  `saveAsTextFile` ganhou um writer por partição para filesystem local e object
  storage. A coordenação registra diferenciais no filesystem local e no MinIO.
- Permanecem válidas as evidências anteriores de `weightCol`, interoperabilidade
  de 13 modelos, Avro com schema HTTPS e Protobuf Any nos cenários comparados.

## Pendências por prioridade

1. **P0 — Lease e publicação sob falha de I/O.** A renovação existe, mas os
   únicos chamadores encontrados são testes. Uma escrita saudável que supere
   o lease padrão de 60 s pode ser rejeitada. A verificação de posse e a
   operação de mover/publicar o arquivo são separadas. Falta um teste que
   suspenda a própria operação de promoção, permita a troca de lease e retome
   o I/O. Também falta validar overwrite sob falha. O Connect apaga o destino
   anterior antes de executar a consulta que gera a nova saída.
2. **P1 — Cancelamento do writer Parquet paralelo.** O writer dispara tarefas
   por partição. Ao receber o primeiro erro durante o join, retorna e deixa
   os demais handles serem descartados. Em Tokio, descartar um JoinHandle
   mantém a tarefa rodando. A limpeza do staging pelo chamador pode concorrer
   com writers ainda ativos. Falta cancelar e aguardar as tarefas, com teste
   de partição que falha enquanto outra grava.
3. **P1 — RDD sob volume e efeitos de linhagem.** O `cartesian` acumula
   fontes replicadas e pares em listas por tarefa. Quando a contagem de
   partições não está disponível via metadados, a descoberta percorre os
   batches da fonte e coleta os IDs. Falta verificar callbacks e acumuladores
   nessa execução adicional, além de memória com partições grandes ou
   desbalanceadas. `saveAsTextFile` retém batches e conteúdo codificado no
   serviço antes de publicar. Falta validar memória e falha na publicação sob
   volume. O teste Python versionado de `cartesian` ainda espera as contagens
   antigas para o Rust, e o de texto verifica número de arquivos só no Spark.
4. **P1 — Regressão das otimizações em cluster.** O benchmark e os focais
   validam casos locais. Falta repetir a regressão de integração no código
   posterior a `ff94e30`, incluindo os novos planos no Ballista, Parquet com
   falha/cancelamento e agregação com cardinalidade alta e pressão de memória.
5. **P2 — Cobertura residual e diferenças aceitas.** Os CSVs ainda classificam
   163 entradas de ML/Graph e 102 de RDD como subconjuntos nativos parciais.
   As quatro operações RDD Hadoop genéricas ficam no plugin JVM. `semanticHash`
   tem valor próprio e `sameSemantics` mantém fallback. `LATERAL` ainda pode
   executar por binding. Continua aceita a diferença de `UNICODE_AI
   COUNT(DISTINCT)` (28 no Spark, 27 no Rust), os planos DataFusion em
   `EXPLAIN`, a ordem sem `ORDER BY` e o trânsito pelo driver da leitura
   remota de texto em modo linha.

## Verificação desta rodada

Reexecutados em binários já compilados: **168/168 SQL**, **130/130 Connect** e
**5/5 GraphX distribuído**, total de **303 testes**. Os 168 testes SQL incluem
os sete focais do ledger e focais das otimizações recentes. O binário Connect
precede `a865a10`. Esses resultados complementam a regressão registrada e
não substituem uma compilação e bateria de integração no mesmo commit.
`target` em 100G, abaixo do teto de 150G.

## Fechamento das pendências P0/P1 em `ef39a50`

Todos os quatro itens técnicos levantados acima (P0 + 3× P1) foram corrigidos,
recompilados no mesmo commit (`ef39a50`), validados em regressão completa e
remedidos no benchmark igualitário `--release`:

1. **P0 — Lease heartbeat, promoção não-destrutiva e `Overwrite` seguro**:
   - `WriteCommitLedger::start_lease_heartbeat` conectado em produção tanto em
     `ConnectSession::execute_write_operation` quanto em
     `NativeQuery::write_to_path_idempotent`, renovando o lease a cada
     `lease_ttl_ms / 3` (`lease_heartbeat_keeps_long_write_alive_past_ttl`).
   - Promoção de arquivos de dados alterada para operação não-destrutiva
     (`hard_link`/`create_new` em disco local e `rename_relative_if_not_exists`
     em object store) com verificação de lease antes **e** imediatamente após
     cada arquivo; `_SUCCESS` só é publicado após criação exclusiva de
     `<commit_id>.json` (`suspended_promotion_resuming_after_lease_switch_cannot_corrupt_peer_output`).
   - `SaveMode::Overwrite` não apaga mais o destino antes de executar a consulta:
     no ledger, a purga ocorre somente em `promote_and_commit_with_options(..., true)`
     após a gravação completa no staging; fora do ledger local, grava em staging
     irmão e faz troca atômica somente em caso de sucesso, invalidando
     `list_files_cache` após escrita (`overwrite_failure_preserves_existing_published_output_in_ledger`
     + `write_overwrite_safety_tests::overwrite_failure_preserves_existing_local_output`).
2. **P1 — Cancelamento do writer Parquet paralelo**:
   - `spark_parquet_write::write_physical_plan_partitions` migrado para
     `tokio::task::JoinSet`: ao primeiro erro, executa `abort_all()` e aguarda
     todas as tarefas irmãs concluírem antes de retornar erro ao chamador
     (`write_partitions_aborts_and_awaits_sibling_tasks_on_error`).
3. **P1 — RDD em streaming, partições explícitas e testes versionados**:
   - `write_text_rdd_with_options` reescrito para streaming por partição em
     staging local (`BufWriter` + encoders streaming `gzip`/`bzip2`/`zstd`) ou
     `put` por partição em object store, sem reter batches ou payloads em RAM.
   - `NativeSession::read_batches` agora coalesce partições explícitas com
     múltiplos batches, corrigindo a divisão indevida de `MemorySourceConfig::repartition_evenly_by_size`
     descoberta no teste de volume de 50k linhas (4 partições preservadas).
   - `cartesian` em `python/spark_rust_rdd.py` emite em chunks de 2.048 linhas e
     faz cache único na descoberta de partições desconhecidas para não disparar
     callbacks/acumuladores duas vezes.
   - Testes versionados atualizados: `python/test_spark_rust_rdd_cartesian_accumulators.py`
     exige as mesmas contagens do Spark clássico (`6/6`, `3/6`, `3/2`) no modo
     nativo e `python/test_spark_rust_rdd_save_text_accumulators.py` exige a
     contagem exata de arquivos `part-*` (`1`, `3`, `2`) também no nativo.
4. **P1 — Regressão compilada no commit `ef39a50` e benchmark `--release`**:
   - **584/584** testes Rust compilados em `ef39a50`: **372/372**
     `--workspace --lib` (`engine-sql` 173/173, `engine-connect` 131/131,
     `engine-rdd` 32/32, `engine-ml` 16/16, `engine-platform` 11/11,
     `engine-graph` 5/5, `engine-cluster` 4/4) + **212/212** `engine-rdd --tests`
     (73 suítes).
   - **Integração local e cluster Ballista** (`master` + 2 `worker`s + `connect`
     compilados em `ef39a50`): 3 testes Python RDD versionados, `cartesian`
     desbalanceado (60k pares) e com contagem desconhecida, `saveAsTextFile` 50k
     linhas plain/gzip + limpeza sob falha, agregação fundida com 50k/100k chaves,
     preservação de overwrite em falha e execução no cluster Ballista de `p01`
     Parquet filtro + `GROUP BY`, `GROUP BY` 40k chaves, escrita Parquet Snappy,
     `cartesian` e `saveAsTextFile` — 100% verdes.
   - **Benchmark igualitário `--release` em `ef39a50`** (4 cores, `MemoryMax=3G`,
     14/14 resultados idênticos): `spark-rust` venceu **14/14** contra Apache
     Spark 4.3.0 (1,72× a 21,02×, Pico RSS `262,7 MB` vs `2.413,2 MB`) e **14/14**
     contra DuckDB 2.0.1 (1,08× a 3,73×, Pico RSS `262,7 MB` vs `689,0 MB`, com
     `p01` em `35,3 ms` vs `38,3 ms` e `p04` em `113,7 ms` vs `345,8 ms`).
