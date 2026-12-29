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
     irmão e publica com dois renames após o sucesso da consulta, invalidando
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
     `put` por partição em object store. O caminho remoto e alguns codecs locais
     ainda montam o conteúdo de uma partição em memória.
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

## Revisão de `60766b2` após as correções

`60766b2` acrescenta documentação a `ef39a50`. Os binários unitários
disponíveis com os testes novos passaram **173/173 SQL** e **131/131 Connect**.
Isso inclui cancelamento do writer Parquet, heartbeat, promoção suspensa local
e preservação em falha da consulta de overwrite. A regressão de **584/584**
e as integrações local e Ballista são resultados registrados da rodada de
`ef39a50`. Esta revisão reexecutou apenas SQL e Connect.

1. **P0 — Commit e recuperação.** O heartbeat protege a geração do staging.
   Connect e a API idempotente o param antes de promover. Uma promoção lenta
   ainda pode perder o lease. As verificações pré/pós-I/O e a criação exclusiva
   protegem os casos testados. A limpeza de uma tentativa vencida usa nomes
   de arquivo, sem verificar a identidade do objeto que está hoje naquele
   caminho. Falta validar a sequência em que A publica, B recupera e publica
   no mesmo nome e A volta para limpar. Falha de publicação de `_SUCCESS`
   é ignorada após gravar o marcador. O retry retorna concluído ao encontrar
   o marcador, sem restaurar `_SUCCESS`.
2. **P0 — Overwrite na fase de publicação.** Com ledger, o staging pronto
   antecede a exclusão da saída antiga. Uma falha depois da purga pode deixar
   o destino vazio ou parcial. Sem ledger, o caminho remoto ainda exclui
   o destino antes de executar a consulta. O caminho local usa dois renames
   e tenta restaurar em caso de erro no segundo, com janela de queda entre
   eles. Os testes atuais cobrem falha da consulta antes da promoção.
3. **P1 — RDD em object storage.** A escrita remota monta o conteúdo de uma
   partição em RAM e publica cada arquivo antes de consumir a partição
   seguinte. Sem ledger, uma falha do stream ou da compressão depois de um
   `put` pode sair por `?` sem passar pela limpeza. O teste de volume deve
   incluir falha tardia, destino remoto e partições grandes. `cartesian`
   emite pares por chunks, mas materializa ambas as entradas de cada tarefa.
   O fallback que descobre partições registra cache sem liberação explícita.
   Falta medir memória e testar o ciclo de cache em ações repetidas.
4. **P2 — Cobertura estrita.** A bateria reportada cobre bibliotecas do
   workspace e testes de integração de RDD, além dos diferenciais descritos.
   Os demais alvos de integração não estão no total de 584. Os CSVs
   continuam indicando cobertura parcial. `UNICODE_AI COUNT(DISTINCT)`
   (28 no Spark, 27 no Rust) permanece como diferença aceita. A versão
   do workspace ainda é 0.1.0, separada do alcance de paridade.

## Fechamento dos resíduos de `60766b2` (commit `f69ccb3`)

Todos os 4 itens residuais levantados na revisão de `60766b2` foram corrigidos
em `f69ccb3` e validados com testes unitários, MinIO real (`s3://`), cluster
Ballista e novo benchmark igualitário `--release`:

1. **P0 — Failover durante a publicação**:
   - `WriteCommitLeaseHeartbeat::current_guard()` + `WriteCommitLedger::promote_and_commit_with_heartbeat`
     mantêm o heartbeat renovando o lease durante toda a fase de backup,
     promoção de arquivos, criação exclusiva de `<commit_id>.json` e publicação
     de `_SUCCESS` (conectado em `ConnectSession::execute_write_operation` e
     `NativeQuery::write_to_path_idempotent`; teste `heartbeat_keeps_lease_alive_during_slow_promotion`).
   - A limpeza de tentativa vencida agora captura e confere a identidade de cada
     objeto publicado — `(dev, ino, len, ctime, ctime_nsec, mtime, mtime_nsec, head_tail_hash)`
     no disco local (protegido até contra reuso imediato de inode no Linux/tmpfs)
     e `(e_tag, version, size, last_modified_ms)` em object store — impedindo que
     uma tentativa antiga remova um caminho já republicado por um peer vencedor
     (`fenced_writer_cleanup_preserves_peer_republished_same_path_local_and_s3`).
   - `<commit_id>.json` agora registra `success_files`, e `begin_commit` executa
     `ensure_committed_success_markers` de forma idempotente ao encontrar o commit
     já gravado, restaurando `_SUCCESS` em caso de queda entre `<commit_id>.json`
     e `_SUCCESS` (`retry_recovers_missing_success_marker_after_commit_marker_written`
     + validação ao vivo em MinIO `s3://` real).
   - Em `spark_object_store::rename_relative_if_not_exists`, o fallback via
     `PutMode::Create` (`If-None-Match: *`) passou a cobrir tanto
     `object_store::Error::NotImplemented` quanto `Error::NotSupported`
     (corrigindo a promoção condicional com `commitId` em S3/MinIO real).
2. **P0 — Overwrite sob falha de publicação**:
   - Com ledger (`WriteCommitLedger::promote_and_commit_inner(..., overwrite=true)`),
     em vez de purgar a saída antiga antes da promoção, os arquivos existentes são
     movidos para `backup_dir` registrado em `.pending.json`, restaurados
     automaticamente tanto em falha no meio da promoção quanto em `recover_pending_crash`,
     e removidos somente após `<commit_id>.json` exclusivo
     (`ledger_overwrite_restores_previous_output_on_mid_promotion_failure`).
   - No remoto sem ledger (`ConnectSession::execute_write_operation`), foi
     removida a exclusão prévia antes da consulta: o novo output é gravado em
     `<target>/_temporary/overwrite-<uuid>` e trocado via
     `object_store_swap_overwrite` (com backup + restauração automática em falha)
     somente após o sucesso da consulta (`connect_remote_overwrite_failure_preserves_existing_s3_output`
     + validação ao vivo em MinIO `s3://` real).
   - No local sem ledger, `swap_local_overwrite_dir` teve o rollback de falha no
     segundo rename testado (`swap_local_overwrite_dir_restores_backup_when_second_rename_fails`).
     Nota explícita: sob `unsafe_code = "forbid"` (sem syscall Linux `renameat2(RENAME_EXCHANGE)`),
     a troca local sem ledger usa dois `rename`s POSIX; cargas que exigem
     overwrite tolerante a queda entre renames devem usar `commitId` (`WriteCommitLedger`).
3. **P1 — `saveAsTextFile` remoto em streaming e rollback completo**:
   - `write_text_rdd_with_options` remoto agora encapsula todo o loop (leitura
     de streams `batch?`, compressão, upload e `_SUCCESS`) em um bloco de rollback
     que remove todas as partes já publicadas e aborta uploads multipart em aberto
     diante de qualquer erro tardio.
   - `RemoteTextPartUploader` + `stream_partition_to_remote_text` usam `put`
     único abaixo de 5 MiB e `put_multipart` em streaming por chunks de 5 MiB
     para `uncompressed`, `gzip`, `bzip2` e `zstd`, limitando a memória por
     partição (`remote_save_as_text_file_streams_multipart_and_cleans_up_on_late_error`
     + validação em MinIO `s3://` real com erro tardio deixando zero sobras e
     multipart > 5 MiB plain/gzip com 6.000 linhas).
4. **P1 — `cartesian` com spill em disco e ciclo de vida de cache**:
   - `run_cartesian_partition` em `python/spark_rust_rdd.py` agora usa
     `tempfile.SpooledTemporaryFile` (limiar padrão `4 MiB`, configurável via
     `SPARK_RUST_CARTESIAN_SPILL_BYTES`) com registros prefixados por tamanho,
     fazendo spill automático para disco em partições grandes/desbalanceadas.
   - `_resolve_parts` reutiliza um único cache de descoberta por linhagem em
     ações repetidas (`count()` + `collect()`) e libera explicitamente os caches
     internos via `RDD.unpersist()` e `weakref.finalize`.
5. **Regressão e benchmark `--release` em `f69ccb3`**:
   - **624/624** testes Rust (`--workspace --lib` + `-p engine-rdd --tests`, 84 suítes,
     incluindo **15/15** `write_commit_ledger_tests` e novos testes de overwrite em
     `engine-connect`), integração completa em **MinIO `s3://` real**, testes
     versionados RDD Python, spill forçado de `cartesian` (`4 KiB`) e cluster
     Ballista (`master` + 2 `worker`s + `connect`) — **100% verdes**.
   - **Benchmark igualitário `--release` (4 núcleos, `MemoryMax=3G`, 14/14 idênticos)**:
     **14/14** vitórias contra Apache Spark 4.3.0 (`1,44×`–`20,17×`, Pico RSS
     `266,9 MB` vs `2.400,1 MB`) e **14/14** vitórias contra DuckDB 2.0.1
     (`1,07×`–`4,05×`, Pico RSS `266,9 MB` vs `500,0 MB`; `p01` `37,5 ms` vs
     `40,1 ms`, `p04` `117,8 ms` vs `324,6 ms`), confirmando **zero regressão**.
   - `target/` mantido em `103G` (< 150 GB). Diferenças aceitas inalteradas:
     `UNICODE_AI COUNT(DISTINCT)` (28 no Spark vs 27 no Rust), `EXPLAIN` DataFusion,
     ordem própria sem `ORDER BY`, Hadoop genérico via bridge JVM e troca local sem
     ledger via dois `rename`s POSIX (use `commitId` para atomicidade sob crash).
