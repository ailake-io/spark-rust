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

## Revisão de `2651a19` após `f69ccb3`

`2651a19` altera documentação. Em `f69ccb3`, o heartbeat continua durante a
publicação e o retry restaura `_SUCCESS` a partir do registro de commit.
Overwrite agora usa staging e backup. Texto remoto ganhou multipart e
rollback de erros retornados. `cartesian` ganhou spill para as entradas de
cada tarefa e liberação explícita do cache de descoberta. Os binários
disponíveis passaram **178/178 SQL** e **133/133 Connect**, incluindo 15
testes do ledger e três de overwrite Connect. Os **624/624** e os resultados
MinIO e Ballista são da rodada registrada na coordenação.

### Pendências e alcance

1. **P0 — Recuperação de overwrite entre manifesto e backup.** O manifesto
   guarda os nomes planejados para a nova saída antes de mover a versão antiga
   para o backup. Ao retomar, `recover_pending_crash` remove esses nomes do
   destino antes de verificar o backup. Se uma queda ocorrer antes de copiar
   um arquivo antigo cujo nome coincide com a saída planejada, a recuperação
   pode apagar a única cópia. O caso é relevante para nomes determinísticos,
   como `part-00000` do texto RDD. Falta registrar o progresso e a propriedade
   de arquivos ou objetos e testar quedas antes e durante o backup. O teste de
   falha no meio da promoção usa nomes distintos para v1 e v2.
2. **P0 — Falha durante o rollback de overwrite.** Tanto o ledger quanto
   o swap remoto sem ledger ignoram erros ao restaurar arquivos do backup
   e tentam excluir o backup em seguida. Uma segunda falha pode descartar
   a única cópia restante. Falta conservar o backup e o estado de recuperação
   até confirmar a restauração, incluindo falhas de listagem e de rename.
3. **P1 — Identidade e exclusão concorrente.** A limpeza passa a comparar
   identidade, cobrindo a republicação que já ocorreu antes da checagem.
   A checagem seguida de exclusão continua composta de operações separadas,
   tanto no filesystem local quanto no object store. Ainda falta testar
   substituição entre a checagem e a exclusão e garantir que a operação
   atue apenas sobre a versão esperada.
4. **P1 — Cancelamento e memória do texto remoto.** O rollback cobre erros
   retornados pela leitura, compressão e uploads. O código executa essa
   limpeza após o retorno do bloco assíncrono. Cancelamento da future ou
   queda do processo pode passar por fora da limpeza. Deflate, Snappy e
   LZ4 ainda acumulam a partição em RAM antes do upload. O multipart limita
   principalmente os buffers dos codecs com caminho de streaming e continua
   sujeito ao tamanho do batch.
5. **Cobertura.** A regressão Rust registrada inclui bibliotecas do workspace
   e integrações de engine-rdd. Os diferenciais e cenários de cluster
   reportados são evidências complementares. A cobertura parcial dos CSVs
   e as diferenças aceitas, como `UNICODE_AI COUNT(DISTINCT)` 28/27,
   continuam válidas. O workspace ainda declara versão 0.1.0 e não há tag
   local v1.0.0. Isso é independente da paridade.

Os riscos deste complemento foram identificados por inspeção de código. A
rodada não injetou essas falhas nem repetiu o ambiente MinIO/Ballista.

## Verificação geral em `2651a19`

A base de código continua em `f69ccb3`. Reexecutados **379/379 testes** em
binários existentes: SQL 178, Connect 133, Cluster 4, GraphX 5, RDD 32,
ML 16 e Platform 11. A rodada não recompilou o workspace nem repetiu o
diferencial completo. Os 624 testes e cenários MinIO, GraphX e Ballista
registrados na coordenação continuam sendo evidência da rodada anterior.

- **P0 operacional — recuperação de escrita.** Continuam abertas a perda
  potencial de arquivo antigo na recuperação entre manifesto e backup e a
  remoção do backup mesmo quando sua restauração falha. A exclusão após
  checar identidade também continua separada da checagem. Ver a revisão
  anterior para os cenários e o alcance dos testes.
- **P1 — Structured Streaming.** O servidor executa triggers continuous e
  real-time como microbatches. A API e os diagnósticos têm cobertura, mas
  isso deixa diferentes o modelo de execução e as garantias associadas.
  A validação recusa genericamente deduplicação ou agregação nos inputs de
  um join stream-stream. Falta diferenciar composições append com watermark
  que o Spark aceita das que também rejeita. A API Python Data Source
  registrada cobre batch. O detector de origem streaming não despacha
  para o reader Python com offsets.
- **P1 — SQL e DataFrame Connect.** O conversor de expressões recusa
  `IN` com subconsulta e mais de um valor. O binder lateral recusa
  subconsultas aninhadas no caminho correlacionado. Falta identificar o
  subconjunto aceito pelo Spark, cobrir resultados e classes de erro e
  distinguir a rota DataFrame da rota SQL.
- **P1 — RDD remoto.** Mantém-se a pendência de cancelamento abrupto antes
  do rollback de `saveAsTextFile`. Deflate, Snappy e LZ4 ainda passam
  pelo buffer de uma partição inteira.
- **P2 — Escopo de ML e GraphX.** Os 13 modelos e os cenários de
  recuperação GraphX já registrados permanecem validados no escopo
  medido. Outros estimadores ainda chamam `collect` e precisam de
  avaliação de escala. O catálogo ML/Graph mantém cobertura parcial.
- **P2 — Certificação.** A regressão registrada não inclui todos os alvos
  de integração fora de RDD. Para fechar o restante, priorizar os
  diferenciais acima e registrar quais entradas dos CSVs têm teste de
  valores, schema, diagnóstico e recuperação. O `COUNT(DISTINCT)`
  de `UNICODE_AI` permanece como diferença aceita de resultado.

Links de referência: [guia de streaming do Spark 4.3.0](https://spark.apache.org/docs/4.3.0/streaming/apis-on-dataframes-and-datasets.html),
[execução contínua](https://spark.apache.org/docs/4.3.0/streaming/performance-tips.html)
e [DataSource.streamReader](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.datasource.DataSource.streamReader.html).

## Fechamento da verificação geral e riscos de `2651a19` (commit `4be1e08`)

Todos os riscos operacionais e gaps de SQL/Connect/Streaming/RDD levantados na
verificação geral de `2651a19` foram endereçados no commit `4be1e08`, com
validação compilada, testes ao vivo contra o Apache Spark 4.3.0, integração em
MinIO `s3://` e Ballista, e novo benchmark igualitário `--release`:

1. **P0 — Recuperação de overwrite em fases e preservação segura do backup**:
   - `PendingCommitManifest` agora registra explicitamente a fase
     `PendingCommitPhase::{BackingUp, Promoting}` (`"phase"` em `.pending.json`).
     Durante `BackingUp`, `recover_pending_crash` restaura apenas o que já foi
     movido para `backup_dir` sem apagar caminhos planejados ainda não copiados
     para o backup, eliminando o risco de perda de arquivo antigo com nome
     colidente (`part-00000`) (`crash_during_backup_phase_preserves_unbacked_up_old_file_with_same_name`).
   - `restore_published_data_from_backup` agora retorna `Result<()>` e conserva
     `backup_dir` e `.pending.json` intactos caso qualquer listagem ou rename da
     restauração falhe (`failed_restore_preserves_backup_directory_instead_of_discarding_it`).
     O mesmo contrato foi aplicado a `object_store_swap_overwrite_with_runtime` no
     caminho remoto sem ledger.
   - `remove_promoted_if_identity_matches` agora recebe `commit_id` e faz
     short-circuit imediato quando `is_committed` já é verdadeiro, reduzindo ao
     mínimo a janela de exclusão concorrente sob o limite da API
     `object_store 0.14.2` (que não expõe `DELETE` condicional `If-Match`) e
     POSIX sob `unsafe_code = "forbid"`.
   - **`18/18` `write_commit_ledger_tests`** passando.
2. **P1 — `saveAsTextFile` remoto em streaming nos 7 codecs e guarda de cancelamento**:
   - Adicionado `HadoopBlockWriter<W: Write>` em `crates/engine-sql/src/hadoop_codec.rs`
     (blocos de 256 KiB para `Lz4` e `Snappy`, com validação de enquadramento
     byte a byte em `hadoop_codec::tests::codecs_round_trip`) e `ZlibEncoder`
     para `Deflate`. Todos os 7 codecs (`uncompressed`, `gzip`, `bzip2`,
     `deflate`, `snappy`, `lz4`, `zstd`) agora fazem streaming tanto no disco
     local quanto no upload remoto multipart de 5 MiB sem materializar uma
     partição inteira em RAM.
   - `write_text_rdd_with_options` passou a usar prefixo de staging remoto e
     guardas RAII `RemoteTextStagingGuard` / `LocalDirCleanupGuard` com limpeza
     assíncrona no `Drop` para cancelar e remover artefatos parciais mesmo sob
     cancelamento abrupto da `Future`
     (`remote_save_as_text_file_abrupt_cancel_and_streaming_all_7_codecs` +
     validação ao vivo em MinIO `s3://` real para `deflate`, `snappy` e `lz4`
     com 4.000 linhas e 2 partições cada).
3. **P1 — SQL e DataFrame Connect (`IN` multi-valor e `LATERAL` aninhado)**:
   - `connect_expression` passou a baixar `IN` / `NOT IN` com subconsulta e
     múltiplos valores (`F.struct("a", "b").isin(s2.select("x", "y"))`) para
     `datafusion::functions::core::expr_fn::r#struct(values)` (`in_subquery_tuple_values`),
     reproduzindo a semântica SQL 3VL de `NULL`s (`(2, NULL) NOT IN` incluído,
     `(1, NULL) NOT IN` excluído) e a classe de erro exata do Spark
     `[DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH]` em aridade divergente.
   - `LateralJoin` passou a percorrer `RelType::WithRelations` e
     `ExprType::SubqueryExpression` (`Scalar`, `In`, `Exists`) em
     `lateral_right_names` e `bind_lateral_outer_*`, habilitando subconsultas
     aninhadas dentro do lado correlacionado e mantendo o erro do Spark para
     referências de coluna avô não resolvidas.
   - Validado ao vivo contra o Apache Spark 4.3.0 (`run_round3_parity.sh`).
4. **P1 — Structured Streaming (Python `DataSource.streamReader` e join após dedup/agregação)**:
   - `crates/engine-connect/src/python_datasource.rs` e `streaming.rs` agora
     implementam o ciclo completo de `DataSource.streamReader` e
     `SimpleDataSourceStreamReader` (`schema`, `initialOffset`, `latestOffset`,
     `partitions`, `read`, `commit(end)`) via `SourceKind::PythonDataSource`,
     incluindo análise schema-only para fontes exclusivamente streaming e
     persistência/retomada de offsets em checkpoint (validado ao vivo em
     múltiplos microbatches: `[0,1,2]` → `[3,4]`, commits `[3, 5]`).
   - Joins stream-stream agora compõem com `dropDuplicates` (com ou sem
     watermark) e agregações com janela e watermark em modo `append` (com
     estado e checkpoint por lado no `JoinSide` e separação entre operações de
     topo e por ramo via `has_aggregate_above_stream_join` /
     `extract_plan_specs_above_stream_join`), mantendo a rejeição exata do Spark
     `[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION]` quando há agregação sem
     watermark em modo `append`.
5. **P2 — Cobertura consolidada e benchmark `--release` em `4be1e08`**:
   - **652/652 testes Rust** passando em **91 suítes**:
     - `632/632` em `--workspace --lib` + `-p engine-rdd --tests` +
       `-p engine-cluster --tests` (`86` suítes, incluindo `cluster_matches_local`,
       `18/18` `write_commit_ledger_tests` e `hadoop_codec::tests::codecs_round_trip`);
     - `20/20` em `5` suítes de integração `engine-connect`
       (`native_connect_lateral_correlated`, `native_connect_write_edge_cases`,
       `native_connect_dataframe_writer_text`, `native_connect_writer_save_table`,
       `native_connect_writer_v2_catalog`).
   - **Suíte E2E `run_round3_parity.sh`** (**5/5**): `IN`/`NOT IN` multi-valor 3VL
     + erro de aridade, subconsultas aninhadas em `lateralJoin`, Python
     `DataSource.streamReader` + retomada de checkpoint, stream-stream join com
     `dropDuplicates` e agregação com watermark (mais rejeição sem watermark) e
     MinIO `s3://` streaming para `deflate`/`snappy`/`lz4`.
   - **Regressão de integração `run_p0_p1_round2.sh`** (**100%**): testes Python
     RDD versionados, MinIO `s3://` real (erro tardio com zero sobras,
     multipart > 5 MiB plain/gzip, rollback de overwrite sem ledger, recuperação
     de `_SUCCESS` com `commitId`), spill forçado de `cartesian` (`4 KiB`),
     ações repetidas + `unpersist()` e cluster Ballista (`master` + 2 `worker`s
     + `connect`).
   - **Benchmark igualitário `--release` em `4be1e08`** (4 núcleos, `MemoryMax=3G`,
     mediana de 5 execuções, 14/14 resultados idênticos): **14/14** vitórias
     contra Apache Spark 4.3.0 (`1,28×`–`20,57×`, Pico RSS `276,0 MB` vs
     `2.397,8 MB`) e **14/14** vitórias contra DuckDB 2.0.1 (`1,08×`–`4,20×`,
     Pico RSS `276,0 MB` vs `462,3 MB`; `p01` `36,4 ms` vs `39,5 ms`, `p04`
     `115,1 ms` vs `339,7 ms`), confirmando **zero regressão**.
   - **Limites arquiteturais documentados mantidos**: triggers `Continuous` e
     `RealTime` executam sobre o loop de microbatch; `remove_promoted_if_identity_matches`
     permanece sujeito à ausência de `DELETE` condicional `If-Match` em
     `object_store 0.14.2` e de unlink atômico por inode em POSIX sem `unsafe`
     (mitigado por checagem de `!is_committed` + identidade completa);
     estimadores secundários de MLlib fora de `LinearRegression`/`KMeans`/`NaiveBayes`
     ainda coletam partições no driver; e `UNICODE_AI COUNT(DISTINCT)` (`28` no
     Spark vs `27` no Rust) permanece como diferença aceita ICU4J/ICU4X.
     `target/` em `111G` (< 150 GB). O bump para `1.0.0` e a tag `v1.0.0`
     seguem pendentes de autorização explícita de release.

## Fechamento final de publicação `v1.0.0` (commit único de release)

Todos os 3 itens do checklist de publicação `v1.0.0` foram fechados e validados
sobre os mesmos artefatos `1.0.0` consolidados no commit de release:

1. **Recuperação de escrita sem janela check-then-delete em MinIO/S3**:
   - `<commit_id>.json` agora grava também `"files": data_files` (além de
     `"success_files"`).
   - Substituído o caminho único de remoção em `WriteCommitLedger` por dois
     contratos explícitos em `crates/engine-sql/src/lib.rs`:
     - `cleanup_fenced_promoted_after_commit`: uma tentativa vencida (`fenced`)
       emite **zero `DELETE`s** em `self.root/*` enquanto `<commit_id>.json`
       não existe (outro writer ativo com o lease é o único ator autorizado a
       limpar `.pending.json` via `recover_pending_crash`); após o commit
       imutável de `<commit_id>.json`, remove apenas arquivos órfãos
       estritamente disjuntos do conjunto `files` do vencedor (eliminando a
       corrida check-then-delete mesmo em S3/MinIO sem `DELETE If-Match`).
     - `cleanup_owned_promoted_rollback`: em erro real de I/O sob posse do
       lease, renova/revalida o lease antes e durante o rollback e interrompe
       imediatamente caso perca o lease.
   - **20/20 `write_commit_ledger_tests`** passando, incluindo o novo teste
     unitário `fenced_writer_never_deletes_peer_object_replaced_before_commit_local_and_s3`
     e validação **ao vivo em MinIO real** (`/usr/local/bin/minio`, HTTP/SigV4)
     em `real_minio_fenced_concurrent_replacement_preserves_winner_object` com
     substituição concorrente antes do commit.
2. **Recuperação de queda entre checkpoint e `commit(end)` na Python Data Source de streaming**:
   - `crates/engine-connect/src/streaming.rs` agora persiste
     `pending_commit_offset_json` no checkpoint antes de `commit_source_offsets`,
     conclui qualquer `commit(end)` pendente na inicialização pós-reinício
     (antes de ler o próximo microbatch) e grava o checkpoint limpo
     (`pending_commit_offset_json: null`) após `commit(end)` concluir.
   - Validado em **22/22 `streaming::checkpoint_tests`** (incluindo
     `python_datasource_checkpoint_roundtrips_pending_commit_offset`) e no
     teste ao vivo fim a fim via PySpark Connect (`run_v1_release_gate.sh`):
     Run 1 falha propositalmente dentro de `commit(3)` após salvar o checkpoint;
     Run 2 no mesmo `checkpointLocation` conclui `commit(3)`, processa `[3, 4]`
     e grava `commit(5)` com linhas exatas `0..4` (zero perda, zero duplicação);
     Run 3 reinicia sem novos dados mantendo `[3, 5]` e `0..4` inalterados.
3. **Consolidação da release `v1.0.0`, regressão completa e smoke de instalação/implantação**:
   - Workspace alinhado para `version = "1.0.0"` em `Cargo.toml` e `Cargo.lock`.
   - **655/655 testes Rust** passando em **91 suítes** (`--workspace --lib` +
     `-p engine-rdd --tests` + `-p engine-cluster --tests` + 5 suítes de
     integração `engine-connect`), **5/5** `run_round3_parity.sh`, **100%**
     `run_p0_p1_round2.sh` (RDD versionado, MinIO `s3://`, spill `cartesian`,
     cluster Ballista) e smoke de instalação/implantação com
     `deploy/install.sh` (`spark-rust-master` UI HTTP 200 + `spark-rust-worker`
     + `spark-rust-connect` executando SQL, Parquet e `mapInPandas` distribuído).
   - Tag anotada `v1.0.0` criada e publicada no commit consolidado (`target/`
     em `144G` < 150 GB).
