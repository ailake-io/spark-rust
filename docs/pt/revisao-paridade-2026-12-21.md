# Revisão de paridade e ponto de retomada — 2026-12-21

**Fotografia histórica desta revisão, anterior às entregas posteriores do Claude em SQL/Connect.** Os pontos de interrupt, CloneSession, ErrorInfo, parâmetros e literais precisam ser lidos com as atualizações posteriores do COORDINATION; não devem ser tratados automaticamente como ausentes no HEAD atual. **A retomada está registrada no COORDINATION.** A implementação mais recente é `bb286df` (janelas fixas em append). A correção do teste de failover e este relatório fecham a validação em andamento. Motor permanece Rust; Hadoop/Scala e dependências de JVM somente pelo plugin.

Esta revisão consolida código, os seis CSVs e evidências existentes. Revalidou as bibliotecas e os casos focais de streaming abaixo. Não reexecutou individualmente as 1.927 entradas dos catálogos, todos os overloads ou a suíte geral de integrações/release/deploy. Cada pendência informa se foi confirmada no código, medida nesta sessão ou herdada de evidência anterior.

## Concluído nesta sequência

| Commit | Entrega | Evidência e limite |
| --- | --- | --- |
| `9ff00ad` | Append com grupo direto pelo timestamp watermarked | Comparação Spark/Rust em três triggers, eventos atrasados, checkpoint e retomada sem entrada nova. Memory sink, plano direto. |
| `0ea9f71` | Fonte TableSnapshot por identidade e multiplicidade | Reordenação e novas duplicatas, recusa de update/delete/esquema alterado, snapshot IPC no checkpoint e retomada em nova sessão. Varredura completa, não CDC transacional. |
| `a3c06cf` | Update emite grupos tocados mesmo sem mudar agregado | Spark/Rust coincidem para soma com zero e -7/+7. GroupBy direto, memory sink, histórico retido. |
| `bb286df` | Janela fixa tumbling em append | Spark/Rust coincidem para janela2s/watermark1s, evento antigo em janela aberta, atraso e NULL; retomadas sem duplicação. Somente duração inteira, sem offset. |

Relatórios: [append](streaming-append-watermark-2026-12-21.md), [snapshot de tabela](streaming-table-snapshot-2026-12-21.md), [update](streaming-update-grupos-tocados-2026-12-21.md) e [tumbling](streaming-tumbling-watermark-2026-12-21.md).

## Resultado da validação encerrada

`cargo test --workspace --lib --offline --locked`: **183 casos principais passaram, zero falhas e zero ignorados**, em nove alvos de biblioteca. O subprocesso do teste de lock/checkpoint não foi somado como caso único adicional.

| Biblioteca | Casos aprovados |
| --- | ---: |
| engine-cluster | 2 |
| engine-connect | 83 |
| engine-core | 0 |
| engine-graph | 0 |
| engine-ml | 4 |
| engine-platform | 11 |
| engine-rdd | 23 |
| engine-spi | 0 |
| engine-sql | 60 |

Os zeros significam ausência de casos nesses alvos `--lib`, não ausência de testes de integração nessas crates. Os **19 testes focais de streaming** estão incluídos nos83 de Connect; não devem ser somados novamente. Os testes de janela e as referências Docker também têm suas evidências separadas e não são uma contagem de funcionalidades completas.

A primeira execução falhou em `engine-cluster::failover_test::failover_stream_resubmits_reads_on_a_new_leader`. O teste ainda esperava que um prefixo >8MiB fosse entregue imediatamente e não repetido. Esse contrato foi substituído pelo spill/retentativa da entrega59. O teste foi corrigido para verificar uma tentativa falha com valores3, duas tentativas no total e **somente `[7,7,7]`** da tentativa bem-sucedida. Nenhuma lógica de produção de failover foi alterada nesta correção. O log inicial foi preservado; a execução completa seguinte passou.

Ambiente de teste: bibliotecas no host, cargo offline/locked. Um PYTHONPATH isolado forneceu somente cloudpickle puro; pandas/PyArrow permaneceram os módulos nativos do host. Referências Spark clássico rodaram em Docker. Os warnings existentes de compilação não foram tratados como falhas funcionais.

Evidências: `target/project_audit/2026-12-21-parity-review/{workspace-libraries.log,workspace-libraries-corrected.log,final-summary.json}` e diretórios `2026-12-21-stream-*`. Target final aproximadamente85GiB, abaixo do limite autorizado de150GB. Containers de teste próprios encerrados.

## Gaps por prioridade para a retomada

| Prioridade | Ponto | Verificação e falta real | Próxima validação necessária |
| --- | --- | --- | --- |
| P1 | Streaming: janelas gerais | Confirmado no guard de `append_aggregate_watermark`: slide diferente da duração, sessão, offset, duração fracionária, múltiplas janelas, transformações intermediárias e outros sinks são recusados. Tumbling simples já funciona. | Ampliar uma combinação por vez, contra Spark, incluindo bordas, alias, timezone e atraso. |
| P1 | Streaming: estado e escala | Confirmado no loop: acumula linhas de entrada, não estado agregado incremental. Update mantém histórico integral; append guarda grupos abertos. | Estado incremental por chave, eviction e testes de memória/dados grandes. |
| P1 | Streaming: durabilidade geral | Checkpoint local existe; testes novos retomam consulta/sessão. Não foi testada queda real do servidor inteiro nem sink memory durável entre processos. | Kill/restart antes/depois de commit, por modo e sink; filesystem remoto e mudança de liderança. |
| P1 | Streaming: múltiplas fontes | Risco identificado na leitura de código, ainda sem probe nesta sessão: `detect_source` escolhe um lado do Join e `rewrite_source` pode substituir os dois Read streaming pelo mesmo lote. Não há certificação de stream-stream join com offsets/estados independentes. | Reproduzir com duas fontes distintas; impedir aceitação silenciosa se o contrato não estiver implementado. Não registrar como falha dinâmica já medida. |
| P1 | Erros e serviços Connect | Confirmado em `server.rs`: interrupt, CloneSession e FetchErrorDetails devolvem unimplemented; UnsupportedPlan é mapeado genericamente para UNIMPLEMENTED. Não há contrato geral ErrorInfo/errorClass/sqlState. | SDK real, tipo de exceção Python, detalhes estruturados e cancelamento de tarefa ativa no scheduler. |
| P1 | Saída do cliente após erro em cluster | Achado do Claude preservado no COORDINATION: Python preso no cleanup gRPC após consulta com erro em modo cluster. Não reproduzido novamente por Codex nesta sessão; causa ainda não confirmada. | Reproduzir com stacktrace do cliente e fechamento da resposta/stream do servidor. |
| P1 | Failover de leitura | Teste >8MiB corrigido e aprovado confirma descarte de prefixo e retentativa. Não há prova de standby real, cursor de retomada ou falha do disco temporário. | Cluster HA real, perdas de conexão e erro de spill. |
| P1 | Failover de escrita | Pendência documentada na entrega60: sem retry de escrita; falta identidade estável e ledger/commit idempotente compartilhado entre líderes. Não habilitar retry cego. Não houve teste de escrita HA nesta sessão. | Queda entre efeito e confirmação, reenvio da mesma operação, exatamente um commit por sink. |
| P1 | RDD accumulators e reexecução | Evidências anteriores confirmam deltas em toDF/saveAsTextFile e subset de actions. Cartesian ainda diverge na reavaliação dos pais; callbacks locais não reproduzem attempts/speculation de tasks distribuídas. Não reexecutados agora. | Matriz de actions, falha/retry, cache, shuffle e consumo parcial, comparada ao Spark. |
| P1 | Certificação do artefato final | Bibliotecas passaram183; integrações completas, bins, release, instalação, Docker Compose e K8s não foram reexecutados nesta revisão. Evidência histórica não certifica o HEAD atual. | Rodar a suíte geral e os fluxos de implantação sobre o snapshot final, com hashes e contagem única. |
| P1/P2 | K8s de exemplo | Reconfirmado no YAML: referência ao PVC spark-rust-data sem definição do PVC e Deployment Connect sem Service próprio. Não houve aplicação em kind. | Definir requisitos/recursos e validar instalação e conectividade em cluster real/kind. |
| P2 | Python/Pandas e RDD distribuídos | Confirmado no código: MapPartitions/GroupMap coletam entradas limitadas e usam subprocessos locais. Guardas de volume/grupos e ausência de barrier continuam. O docstring foi corrigido na entrega70; não deve mais ser usado como evidência de execução Python distribuída ou de perda total dos deltas já tratados. | Distribuição real nos executores e correção desse texto documental; testar múltiplos workers, falhas, tipos e limites. |
| P2 | ML transform e treinamento | Confirmado em ml_command.rs: há dispatch de transforms nos workers, mas VectorAssembler e outros caminhos vêm após query.collect; ajustes remanescentes também coletam dados. QuantileDiscretizer mantém limites/fallback. | Matriz por classe com caminho físico, parâmetros, metadata, persistência, escala e worker perdido. Não tratar todos os143 registros como ausência. |
| P2 | GraphX | Cabeçalho e implementação confirmam execução local, sem runtime distribuído de mensagens, partições, scheduling e recuperação GraphX. | Algoritmos em grafos particionados, mensagens e falha de worker contra Spark. |
| P2 | Lateral/canonicalização | Limites locais de lateral permanecem (10mil entradas,250mil saídas,256MiB); paridade geral Catalyst/semanticHash/sameSemantics não certificada. Não reexecutados agora. | Casos correlacionados aninhados, acima dos limites, plano distribuído e equivalência positiva/negativa. |
| P2 | Schemas, metadata e SQL | Existem correções e testes; a matriz universal de nullability, metadata aninhado/UDT, override de LocalRelation, ANSI, timezone e coerções continua incompleta. Novas janelas validaram valores/alias; schema universal não foi certificado. | Diferenciais por tipo/overload, inclusive schema capturado na referência de janela. |
| P2 | Avro | Confirmado no match de opções: from_avro aceita mode,avroSchema,datetimeRebaseMode e rejeita as demais. | Union IDs, recursão e positional matching, separando UDF de reader/writer. |
| P2 | Protobuf | Confirmado: to_protobuf lê opções e as descarta; código observa que emitDefaultValues pode não mudar bytes no Spark. Não concluir que toda opção ignorada seja bug. | Probe individual por opção, descriptor, Any e recursão; resolver externo quando aplicável. |
| P2 | RDD cache, broadcast e resource profiles | Cache/checkpoint locais existem. Snapshot e ciclo de vida local de Broadcast foram corrigidos e comparados com Spark na entrega70; ver rdd-broadcast-lifecycle-2026-12-21.md. Distribuição/replicação/off-heap e ciclo de vida distribuído de broadcast não estão certificados. CSV declara collectWithJobGroup/getResourceProfile/withResources ausentes. | Workers distintos, eviction/spill, falha/liderança, grupos/perfis e cancelamento. |
| P3 | JPEG YCCK | Testes usam tolerância e evidência anterior registra diferença de pixels; não houve nova medição pixel a pixel. | Decoder/conversão e corpus diferencial se igualdade exata for requisito. |
| Plugin JVM | Hadoop/Scala | CSV declara quatro saveAsHadoop* sem suporte correspondente; callbacks/listeners Scala não são hospedados pelo motor. | Implementação/teste somente no plugin JVM, preservando o motor Rust sem JVM. |

## Varredura código × documento (após `bfe52d5`)

Conferido item a item no código do HEAD (33 commits após `bb286df`).

**Já resolvido, linha da tabela acima desatualizada:**
- Erros e serviços Connect: `interrupt` (all/tag/operationId), `CloneSession` e `FetchErrorDetails` estão implementados em `server.rs`; erros saem com `google.rpc.ErrorInfo`, `errorClass` e SQLSTATE. Falta só cancelar tarefa já em execução no scheduler de cluster.
- SQL/DataFrame corrigidos nesta sessão contra Spark 4.3.0 (comparação por scripts): aritmética decimal, PIVOT SQL, outer JOIN USING, inserts em tabela de catálogo, partições NULL, inferência JSON/CSV, `_SUCCESS`, timezone de sessão, `to_json`, `F.window` tumbling, `struct('*')`, qualquer agregação em frame deslizante, `mapInArrow` com nulabilidade, `EXPLAIN` com coluna `plan`, `range() JOIN range() USING`.

**Confirmado ainda pendente no código:**
- Streaming: janela deslizante/sessão/offset/fracionária recusadas (`append_aggregate_watermark`); estado não incremental; sink só memory para agregação.
- Streaming com duas fontes: `rewrite_source` troca os dois lados de um Join pelo mesmo lote, sem recusa. Bug silencioso.
- K8s (`deploy/k8s/spark-rust.yaml`): PVC `spark-rust-data` usado e não definido; Deployment do Connect sem Service.
- Python `mapInPandas`/`mapInArrow`/RDD: subprocesso local no servidor Connect (`python_map_partitions.rs`), não nos workers. O docstring de `python/spark_rust_rdd.py` ainda diz que o trabalho “stays distributed”: texto errado.
- RDD: sem `saveAsHadoop*`, `getResourceProfile`, `withResources`, `collectWithJobGroup`, barrier.
- ML: 40 `collect().await` em `ml_command.rs` (treino/transform coletam no driver).
- GraphX: só local (cabeçalho de `engine-graph`).
- Avro `from_avro`: só `mode` e `avroSchema` (mais rebase); demais opções recusadas.
- Lateral correlacionado: limite de 250 mil linhas de saída.
- SQL: subquery escalar correlacionada com predicado não-igualdade falha (DataFusion); escrita ORC de decimal e tipos aninhados não suportada (crate `orc-rust`); `LEFT JOIN USING` entre dois `range()` devolve `id` nulo.
- Certificação final (suíte de integração, release, Docker Compose, kind) não executada sobre o HEAD.

## Leitura correta dos CSVs

O [inventário por registro](paridade-inventario-2026-12-21.csv) preserva os status dos seis catálogos. São **1.927 registros sobrepostos**, não1.927 funcionalidades únicas ou testes aprovados.

| Catálogo | Registros | Leitura correta |
| --- | ---: | --- |
| DataFrame | 212 | 153 subsets testados,36 audit_pending,9 coverage_audit_required e14 outros status. Não são153 APIs completas. |
| RDD | 106 | 40 subsets locais parcialmente testados,15 pendentes de auditoria,43 com semântica Spark não verificada,7 ausências declaradas e1 subset Rust local. |
| ML/Graph | 143 | Todos partial_native_rust; requer avaliação por classe/parâmetro/caminho de execução. |
| SQL builtin | 573 | Status misturam evidência SQL histórica, subsets, providers e lacunas de auditoria. |
| PySpark functions | 568 | Evidência SQL não certifica o wrapper Python nem todos os overloads. |
| Providers DataFusion | 325 | Registro de função não certifica semântica Spark. |

A contagem de status é documental. O CSV de inventário marca explicitamente que cada entrada não foi executada individualmente nesta revisão. Não calcular percentual único de paridade a partir desses totais.

## Retomada

1. Ler COORDINATION e confirmar reservas do outro agente; notas do Claude de erros gRPC/implantação foram preservadas sem incluí-las nos commits do Codex.
2. Conferir HEAD, git status e target. Esta pausa não deixa testes/containers próprios rodando e não remove evidências.
3. Priorizar o probe de múltiplas fontes streaming e fechar o contrato de erro/cancelamento Connect; depois ampliar janelas/estado e contratos duráveis por sink. Manter cada entrega isolada e testada.
4. Completar a validação de schema/timezone das novas janelas. Comparar o schema Spark salvo em `2026-12-21-stream-windows/classic-results.json`.
5. Executar a suíte geral final, release e deploy quando as correções necessárias estiverem fechadas. Os183 casos de biblioteca não substituem essa etapa.

As pendências deste relatório são o ponto de partida documentado; nenhuma alegação de paridade total foi feita.

## Bloqueadores fechados (2026-12-21, noite)

- Resolução de colunas sem distinção de maiúsculas (`col("a")` acha `A`; nome de saída como digitado; SQL e `selectExpr`/`filter` em string).
- Join com colunas de mesmo nome: `df1.x == df2.x`, `select(df1.x)`, `drop(df1.x)`, self-join `USING` — idênticos ao Spark.
- `Column.eqNullSafe` (`<=>`).
- Stream-stream join: recusado com `stream-stream joins are not supported yet` (antes juntava o stream com ele mesmo). Suporte real pendente.
- ANSI/não-ANSI idêntico ao Spark no diferencial `ansi.py`: `to_date`/`to_timestamp` inválidos → CAST_INVALID_INPUT; `make_date` fora de faixa → DATETIME_FIELD_OUT_OF_BOUNDS; `'a' + 1` vira DOUBLE (NULL sem ANSI, erro com ANSI); `sum` de inteiros com ANSI → ARITHMETIC_OVERFLOW; `cast('1e3' as int)` sem ANSI → NULL.
- Subqueries do DataFrame (`WithRelations`/`SubqueryExpression`): `scalar()`, `exists()`, `isin(df)`, correlação por `outer()`/nome externo — idênticos ao Spark.
- Subquery escalar correlacionada não-equi (SQL e DataFrame, ex. `WHERE u.id <= t.id`): reescrita para row_number + LEFT JOIN + agregação por linha (scalar_subquery_fallback.rs).
- Catálogo SQL: `TBLPROPERTIES` no CREATE guardado; `SHOW TBLPROPERTIES [(k)]`, `ALTER TABLE SET/UNSET TBLPROPERTIES`, `SHOW CREATE TABLE`, `SHOW PARTITIONS`, `SHOW COLUMNS`, `INSERT ... PARTITION (p='x')`, `Catalog.recoverPartitions`, `Catalog.dropGlobalTempView` — idênticos ao Spark. `CREATE [TEMPORARY] FUNCTION ... AS 'classe'` depende de classe JVM: fica para a fase do plugin JVM.
- Views persistentes (`CREATE [OR REPLACE] VIEW`, `DROP VIEW [IF EXISTS]`): guardadas no catálogo compartilhado, listadas como `VIEW`, view sobre view — idênticas ao Spark.
- Funções: `hmac(.., 'SHA-1')`; `inline`/`inline_outer`/`stack`/`json_tuple` no DataFrame (linhas e nomes do Spark); `inline(array(struct(..)))` no SQL nomeia `col1..`; `extract` (SQL: nome `extract(year FROM ..)`; DataFrame `F.extract`); `count(F.expr('*'))`. `session_window` (SQL e DataFrame, com chaves de grupo, NULL descartado) — idêntico ao Spark.
- Resultados/nomes corrigidos (diferencial `wr.py` idêntico): `concat` de arrays no DataFrame; `map_zip_with`; `from_json`/`from_csv` com StructType; `regr_count` e outros sem sinal saem BIGINT; intervalos dia-hora coletados como duração (ano-mês: NOT_IMPLEMENTED; calendário: mesmo erro do cliente que no Spark); `uuid(seed)`; `window(...)` no SELECT SQL; nomes `INTERVAL '05' MINUTE`, `lambdafunction(..., namedlambdavariable())`, `LOG(E(), x)`, `mode() WITHIN GROUP`, `percentile(x, p, 1)`, `time_bucket(..., TIMESTAMP '1970-01-01 00:00:00')`, frame ROWS de `counter_diff`.
- Diferencial dos exemplos de funções SQL: 1309/1340 iguais (era 1201). Corrigidos: tipo TIME exige `spark.sql.timeType.enabled` (UNSUPPORTED_TIME_TYPE como no Spark; literais aceitos em `date_format`/`make_timestamp*`); bytes de VARIANT (sem flag sorted no header, inteiros na menor largura, `variant_strip_nulls` de null no topo, metadata do pai em `variant_explode`); `spark.sql.parser.escapedStringLiterals`; `window`/`session_window` com string no fuso da sessão, `session_window.start` em SQL com qualquer agregação; nomes de literais TIME/TIMESTAMP, `now()`, `shuffle`, `overlay`, `array_sort`, `-0.0`, data ± intervalo; `make_interval` coletado dá UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION.
- Restante do diferencial: não determinístico (aes IV, ordem sem ORDER BY, tempo atual, empate de approx_top_k), ULP de float (kurtosis/skewness/regr_*), avro (Spark sem o pacote), `try_avg` de intervalo, `timestamp_nanos`, `date_trunc` de TIME.
- Resolvido (2026-12-22): espera de ~60 s na saída do cliente Python era o `CleanCache` de ML do `atexit` sem `ml_command_result`.
- ORC: escritor nativo grava DECIMAL (cópia `vendor/orc-rust` com encoder DECIMAL; Spark lê de volta igual) e leitura de diretório unifica nulabilidade entre arquivos (ORC DECIMAL do Spark agora lê). Tipos aninhados (struct/array/map) no escritor ORC seguem pendentes.
- Nomes: intervalo com faixa (`INTERVAL '1 02' DAY TO HOUR`).
- Erro de coluna não resolvida: `UNRESOLVED_COLUMN.WITH_SUGGESTION` com até 5 sugestões por distância de edição (qualificadas quando o nome é qualificado), como no Spark; `WITHOUT_SUGGESTION` só sem colunas visíveis. Falta só o sufixo de posição (`line 1 pos 7`).
- DataFrame: `_joinAsOf` (backward/forward/nearest, tolerância, exact, inner/left, `on` por nome ou expressão) igual ao Spark; `withWatermark` em batch é no-op; `sameSemantics` cobre LocalRelation/Read/ToDF/Sort/Limit/Aggregate; `spark.tvf.*` (geradores e demais funções de tabela via SQL); `explode`/`posexplode` de expressão (não só coluna) em `select` e `withColumn`; `udf.register` sem tipo devolve STRING como o worker Python do Spark; `sql_keywords()` com as 444 palavras e coluna `reserved`; mensagens de `checkpoint` sem diretório e `dropDuplicatesWithinWatermark` em batch.
- `lateralJoin`: referências externas por nome (`col.outer()` não marca o proto), por alias (`a.id`) ou plan id; lados direitos com ToDF/CachedLocalRelation; inner/left/condição/agregação iguais ao Spark.
- UDTF Python em SQL: tipo de retorno DDL de um campo (`x int`); argumento `TABLE(nome)`/`TABLE(consulta)` chega ao `eval` como `Row` com todas as colunas; `PARTITION BY`/`WITH SINGLE PARTITION` + `ORDER BY` agrupam e ordenam como o Spark; `eval` sem `yield`; cláusulas depois da chamada (`WHERE`, `ORDER BY`, `LIMIT`, alias); `TABLE t` sem parênteses dá o mesmo `INVALID_SQL_SYNTAX` do Spark.
- UDTF Python via DataFrame (`T(lit(3))`, expressões, `asTable()` com `partitionBy`/`withSinglePartition`/`orderBy`) e argumentos de expressão em SQL; kwargs em UDF Python no DataFrame (`f(col, b=lit(5))`, inclusive pandas_udf).
- Argumento nomeado em SQL para UDF Python registrada (`f(id, c => 7)`, com lacunas de parâmetros com default) e nomes de coluna `f(id, c => 7)` em SQL e DataFrame.
- `explain()` e `EXPLAIN [EXTENDED|FORMATTED|COST|CODEGEN]` com as seções do Spark (`== Parsed/Analyzed/Optimized Logical Plan ==`, `== Physical Plan ==`); o corpo do plano é o do DataFusion (ids `#N` e codegen da JVM não se aplicam).

- Leitura: opções de seleção de arquivos (`pathGlobFilter`, `recursiveFileLookup`, `modifiedBefore/After`, `basePath`) e `mergeSchema` no Parquet local; texto com `schema` de uma coluna string (erros do Spark para outros tipos/colunas) e `lineSep`.
- Escrita Parquet/CSV/JSON local: arquivos `part-NNNNN-<uuid>-c000.<codec>.<ext>` (`.c000` com ponto em partições), `compression` e `spark.sql.parquet.compression.codec` (padrão snappy, erro `CODEC_NOT_AVAILABLE`), sidecars `.crc` do Hadoop (inclusive `._SUCCESS.crc`) validados pelo próprio Spark na leitura.
- XML: leitura (`rowTag` obrigatório, atributos com prefixo, `_VALUE`, arrays por repetição, inferência bigint/double/boolean/date/timestamp no fuso da sessão, campos ordenados, `excludeAttribute`, `nullValue`, `ignoreSurroundingSpaces`, `inferSchema`, schema do usuário) e escrita (`rootTag`/`rowTag`, atributos, layout de 4 espaços, `_SUCCESS` e `.crc`) iguais ao Spark.
- ORC: escrita de struct/array/map aninhados (encoder no vendor orc-rust), colunas `Utf8View` e timestamps com fuso; leitura devolve timestamps em microssegundos (antes falhava com `timestamp_*_nanos`); `partitionBy` local na escrita e descoberta de partições/opções de seleção de arquivos na leitura. Spark lê nossos arquivos e nós lemos os dele. Falta: `sortBy` e `partitionBy` em object storage.
- JSON (leitura local até 256 MiB): leitor próprio com inferência do Spark (campos ordenados, bigint/decimal/double/string, `prefersDecimal`, `primitivesAsString`, `dropFieldIfAllNull`), `_corrupt_record`/`columnNameOfCorruptRecord`, `mode` PERMISSIVE/DROPMALFORMED/FAILFAST, resultados parciais com schema do usuário, `multiLine`, arrays no topo, partições e seleção de arquivos. CSV: seleção de arquivos, `_c0..` sem header, campo vazio nulo com `nullValue`, subdiretórios sem `=` ignorados como no Spark. Escrita CSV: `quoteAll`, aspas escapadas com `\`, `compression`; JSON: `compression`. CSV local até 256 MiB: leitor próprio com linhas irregulares, `mode`, `_corrupt_record`, inferência do Spark (int/bigint/decimal/double/date/timestamp/boolean). Escrita JSON `ignoreNullFields=false` (local, sem partição). Acima de 256 MiB o CSV segue no DataFusion (linha malformada falha).
- DDL/DML: `CREATE TABLE ... LOCATION` (externa) e sem `USING` (parquet), `INSERT OVERWRITE ... PARTITION (p=v)` só na partição, `INSERT INTO t (cols)` com `DEFAULT`, `ALTER TABLE` ADD COLUMNS / ADD|DROP [IF [NOT] EXISTS] PARTITION / RENAME TO (move dados gerenciados) / erro do Spark em RENAME COLUMN, `DESCRIBE [TABLE] EXTENDED|FORMATTED`, `SHOW VIEWS`, `COMMENT ON TABLE`, `TRUNCATE TABLE`, `ALTER VIEW ... AS`. Diferencial ddl.py igual ao Spark exceto `Created Time` (horário/fuso). Falta: comentário de coluna, `DESCRIBE t col`.
- Saída do cliente Python: o `CleanCache` de ML enviado no `atexit` agora responde `ml_command_result` como o Spark; antes o processo podia ficar 60 s+ preso no shutdown do gRPC (com erro de consulta, `count`, `createDataFrame`).
- Nanossegundos: `timestamp_nanos`/`unix_nanos` funcionam sem a conf (como no Spark; `typeof` = `timestamp_ltz(9)`, `unix_nanos` decimal(21,0)); resultado/schema com timestamp em ns falha com `UNSUPPORTED_OPERATION` como no Spark Connect; `TIMESTAMP[_NTZ|_LTZ](7..9)` e `current_timestamp(7..9)` sem `spark.sql.timestampNanosTypes.enabled` dão `FEATURE_NOT_ENABLED`. Erro `UNRESOLVED_COLUMN` com sufixo `; line L pos P;` (SQL) ou `;` (DataFrame).
- Intervalos ANSI: `CAST(x AS INTERVAL <início> [TO <fim>])` (strings nos formatos do Spark ou `INTERVAL '...' <q>`, numéricos na unidade final, intervalo→intervalo truncando para zero, erros `INVALID_INTERVAL_FORMAT`/`DATATYPE_MISMATCH`), intervalo→numérico exato, texto de todos os qualificadores dia-hora, VALUES alargando qualificadores, `avg`/`mean` de intervalos (HALF_UP, `INTERVAL_ARITHMETIC_OVERFLOW`). Pendente: mensagem `CAST_OVERFLOW` de intervalo→TINYINT e `DATATYPE_MISMATCH` de intervalo→DOUBLE (hoje erro do Arrow).
- TIME: `CAST(TIME AS TIMESTAMP)` e `date_trunc(unidade, TIME)` usam a data atual da sessão; `CAST_INVALID_INPUT` nomeia o tipo alvo (`TIME(6)`, `INT`, ...).
- Catálogo: comentários de coluna (CREATE, ADD COLUMNS, `ALTER COLUMN ... COMMENT`, `CHANGE COLUMN`) no schema, `CREATE TABLE ... COMMENT`, `DESCRIBE [EXTENDED] t col`, `NOT_SUPPORTED_CHANGE_COLUMN`; DESCRIBE EXTENDED com buckets e `Storage Properties`; Created Time no fuso do sistema como a JVM.
- Ordem de linhas: `collect` concatena partições na ordem do plano e o scan lê arquivos maiores primeiro (como o empacotamento do Spark); freqItems na ordem do HashMap do Scala. Empates de tamanho seguem o caminho (no Spark a ordem do diretório é arbitrária).
- Decimal: `CAST(n AS INT)` explícito vale DECIMAL(10,0) na aritmética; nomes de coluna com `INT`/`DECIMAL(10,0)`.
- Erros legados `_LEGACY_ERROR_TEMP_*` sem o prefixo de classe; leitor Parquet ignora opções desconhecidas (recusa só `datetimeRebaseMode/int96RebaseMode=LEGACY`); tabela ilegível no catálogo não quebra comandos das outras.
- CSV local: leitor nativo em streaming (duas passadas, lotes de 8192 linhas, `_corrupt_record` relido do arquivo só quando malformado) até 2 GiB (`SPARK_RUST_NATIVE_CSV_MAX_BYTES`); acima disso usa o leitor do DataFusion, onde linhas malformadas falham a leitura. JSON local segue com limite de 256 MiB. Tabelas de catálogo em object storage (S3 testado com SeaweedFS): leitura, INSERT em append, `CREATE TABLE ... LOCATION` externo sem regravar, `PATH_NOT_FOUND`. Gap cosmético: ordem de `Storage Properties` (o map protobuf do Connect não preserva ordem).
- Funções: `SHOW [USER|SYSTEM|ALL] FUNCTIONS [IN db] [LIKE]`, `DESCRIBE FUNCTION [EXTENDED]` (textos e classes das 591 builtins do Spark 4.3.0 embutidos), `CREATE [OR REPLACE] FUNCTION ... AS 'classe' [USING JAR|FILE|ARCHIVE]` persistido no catálogo, `DROP [TEMPORARY] FUNCTION`, erros do Spark (`ROUTINE_ALREADY_EXISTS`, `ROUTINE_NOT_FOUND`, `FORBIDDEN_OPERATION`, `INVALID_TEMP_OBJ_QUALIFIER`, `INVALID_SQL_SYNTAX.*`); `Catalog.listFunctions/getFunction/functionExists` com classe, descrição e funções de usuário. Limite JVM: chamar uma função `CREATE FUNCTION` dá `CANNOT_LOAD_FUNCTION_CLASS` (sem classpath JVM); `CREATE TEMPORARY FUNCTION` exige a ponte JVM ativa.
- Claude 2026-12-22: DESCRIBE EXTENDED Storage Properties com ordem idêntica ao Spark (ordem do writer preservada no wire; regra Map1-4/CHAMP). Leitura de arquivos sem ORDER BY agora determinística e na ordem do Spark (tamanho desc, empate pela listagem do diretório; work stealing desligado). Resta: empates entre arquivos de nomes UUID diferentes (ruído).
- Claude 2026-12-22: CSV com mode DROPMALFORMED/FAILFAST segue o column pruning do Spark: leitura no scan, só colunas pedidas; count()/select parcial/filter idênticos ao Spark 4.3.0.
