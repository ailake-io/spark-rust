# Levantamento de paridade com Spark 4.3.0 — 2026-12-22

Conferido no código do HEAD `ccee8a5` e com probes contra o Spark 4.3.0 de referência (porta 15003). Substitui a tabela "Gaps por prioridade" de [revisao-paridade-2026-12-21.md](revisao-paridade-2026-12-21.md) onde ela ficou desatualizada.

## Fechado desde a revisão de 2026-12-21 (linhas da tabela antiga obsoletas)

- Erros/serviços Connect: interrupt, CloneSession, FetchErrorDetails e ErrorInfo com errorClass/SQLSTATE implementados.
- K8s de exemplo: PVC `spark-rust-data` e Service `spark-rust-connect` definidos; validado em kind e Docker Compose com a imagem release.
- Saída do cliente após erro: era o `CleanCache` de ML; corrigido.
- SQL: subquery escalar correlacionada não-equi, `LEFT JOIN USING` entre `range()` e escrita ORC de decimal/aninhados batem com o Spark.
- Catálogo: tabelas em object storage (S3), `CREATE TABLE ... LOCATION` externa, funções SQL (`SHOW/DESCRIBE/CREATE/DROP FUNCTION`), `Storage Properties` na ordem do Spark.
- Leitura: CSV nativo em streaming até 2 GiB, column pruning do CSV em DROPMALFORMED/FAILFAST, ordem de linhas de scans sem ORDER BY determinística e igual à do Spark.
- Diferenciais locais com 0 linhas diferentes: cs, ct, fn, sub, mf, tvf, jn, misc, cm, cc, rwo, jk, orcn, sw3, xm, cm (CSV modes). Restos não-bug: `cat` (tabela sobrando na referência), `api` (texto do explain), `ddl` (Created Time; empate de arquivos com nomes UUID), `rd` (número de arquivos de `pq_compress`).

- DataFrame (2026-12-23): auditoria diferencial de 66 casos com 63 iguais (restam o texto do plano que o Spark anexa a erros de análise e os UUIDs dos arquivos). Fechados: dados locais (`createDataFrame`, `VALUES`) em `min(linhas, núcleos)` partições como o `LocalTableScan` (repartition, mapInPandas, escrita, UDTF e `sample` iguais; sob agregação/join/sort ficam numa partição para manter a ordem do Spark); `sample` com reposição acima de 0,4 pelo `PoissonDistribution` do commons-math (Well19937c portado); `rand(seed)` por partição; `sampleBy`/`randomSplit`; células vazias do `pivot` como NULL; `unpivot`/`melt`/`transpose` com tipo comum e erros do Spark; UDTF com `asTable()` sem `PARTITION BY` roda uma instância por partição de entrada; coluna de outro DataFrame dá `CANNOT_RESOLVE_DATAFRAME_COLUMN`; schema de leitura Parquet incompatível dá `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH` na execução (matriz do `ParquetVectorUpdaterFactory`); ORC escreve um arquivo por partição com o codec no nome (padrão zstd, opções `compression`/`orc.compress`); `PATH_ALREADY_EXISTS`, `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS` e `'path' is not specified` com as classes do Spark.
- Agregados sensíveis à ordem (`collect_list`, `first`, `last`, `string_agg`, `max_by`…) sobre entrada com várias partições juntam os parciais na ordem das partições, como o reducer do Spark (antes, na ordem de chegada).
- `collect_list`/`collect_set`/`array_agg` com GROUP BY usam o GroupsAccumulator do `array_agg` do DataFusion (ordem de chegada estável, grupo vazio → `[]`): 3 milhões de grupos caíram de 18,7 s para 2,4 s no build debug (Spark 1,3 s); 1000 grupos de 1,1 s para 0,5 s. Removido o limite local de 1 milhão de itens por array em `collect_*` e `listagg(DISTINCT)` (o Spark não tem; 1,5 milhão de itens dava erro). O estado vivo de todos esses acumuladores juntos fica limitado por `SPARK_RUST_COLLECT_MAX_BYTES` (padrão 1 GiB, a memória padrão do driver no modo local do Spark). Colunas do usuário chamadas `__spark_partition_id`/`__spark_partition_row` convivem com `spark_partition_id()`/`rand(seed)` como no Spark (as colunas auxiliares pegam um nome livre).
- `collect_set` devolve na ordem do Spark: o buffer do Spark é um `scala.collection.mutable.HashSet` (ordem por bucket `improveHash(x.##) & (cap-1)` e hash; capacidade pelo maior parcial no merge, como o `sizeHint` do `addAll`), com `-0.0`/NaN normalizados; reproduzido para inteiros, datas, timestamps, double/float, boolean, strings, binary e decimais (hash do `scala.math.BigDecimal`: inteiro como BigInt, valor exato em double como o double, senão `mixLast` do não escalado com a escala) — diferencial com 50 consultas, com e sem GROUP BY e em janelas. Structs e arrays mantêm a ordem de primeira ocorrência (o hash do Spark depende de a linha ser `GenericInternalRow` ou `UnsafeRow`). Sem GROUP BY, tipos de largura fixa deduplicam por `HashSet<i64>` (sem alocação por linha).
- Sketches Theta e Tuple no binário do Spark (DataSketches): Theta sai como `CompactSketch.toByteArrayCompressed()` (v4 com deltas de hash empacotados em bits; v3 quando vazio ou com um hash) e o agregado devolve o resultado do `Union` (as k menores); `theta_union`/`theta_union_agg` usam o lgK do argumento (padrão 12); double `-0.0` hasheia como `0.0`. Tuple sai no formato compacto (família 9: hash + resumo f64/i32 + byte do modo), na ordem dos slots da tabela do Union. Lemos sketches v3/v4/tuple gravadas pelo Spark. Diferencial com 19 consultas: bytes idênticos, fora a ordem de duas entradas de Tuple que colidem no mesmo slot (depende da ordem de merge das partições do Spark; mesmo conjunto e estimativa).
- HLL (`hll_sketch_agg`/`hll_union`/`hll_union_agg`/`hll_sketch_estimate`): porte do HLL_8 do DataSketches 6.2.0 — mesmo binário (`toUpdatableByteArray`), modos LIST/SET/HLL, regras do `Union`, estimadores HIP e composto; 100 mil valores dá 102.878 como o Spark. Os parciais são unidos em ordem de partição, como no Spark. Nomes de coluna com os argumentos padrão (`hll_sketch_agg(id, 12)`, `theta_union(t, t, 12)`, `tuple_sketch_agg_double(k, v, 12, sum)`, `approx_top_k(x, 5, 10000)`…). Diferença restante: binários HLL_4/HLL_6 vindos de fora do Spark são recusados; e quando a entrada de `hll_union_agg` vem de um GROUP BY, a ordem dos grupos pode diferir do Spark (afeta só a ordem dos cupons no binário em modo LIST).
- Fuzz SQL diferencial (`scratchpad/fz/fz.py`, 1.600 consultas aleatórias determinísticas sobre uma tabela com NULL, NaN, -0.0, decimais e datas): valores e nomes iguais ao Spark, fora o último dígito de `variance`/`stddev` (ordem de soma depende do particionamento físico do Spark). Correções vindas dele: nome `between(x, a, b)`; nomes de `lag`/`lead` (`lag(x, 1, NULL) OVER (... ROWS BETWEEN -1 FOLLOWING AND -1 FOLLOWING)`) e `nth_value ... ignore nulls`; `double(x)`/`int(x)`/... nomeados pelo argumento; literal float `1.5f` → `1.5`; `round(double)` devolve `0.0` em vez de `-0.0`; `cast(NaN/±Infinity AS DECIMAL)` dá NULL; overflow de cast para decimal dá `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` (o valor mostrado é o arredondado na escala de destino quando a entrada tem mais casas; o Spark mostra a entrada); `DIVIDE_BY_ZERO` dentro de agregados vira `ArithmeticException` com o texto completo; coluna fora do GROUP BY dá `MISSING_GROUP_BY`/`MISSING_AGGREGATION`. Ainda aberto: `double div int` dá erro com outra classe (Spark: `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES`).
- Operadores binários com string, boolean e fracionário como no Spark 4 (ANSI): string contra inteiro vira BIGINT (`'3' * 2` é bigint, `'1.5' = 1` dá CAST_INVALID_INPUT para BIGINT), contra fracionário vira DOUBLE; duas strings ou string com NULL dão `BINARY_OP_WRONG_TYPE`; `div` aceita string (vira BIGINT) e dá `BINARY_OP_DIFF_TYPES`/`BINARY_OP_WRONG_TYPE` com float/double; `& | ^` com double/decimal/boolean e `+` com boolean dão os erros do Spark. Sem ANSI strings viram DOUBLE e as mesmas checagens valem. Vale também para DataFrame (`col('s') + col('i')`, `bitwiseAND`), que antes falhava com string. `abs`/`pmod`/`shiftleft` aceitam string, `~` e `data ± não-INT` dão o `UNEXPECTED_INPUT_TYPE` do Spark (`date_add`/`date_sub`). Faltam: `-'2'`, nome de coluna `date_add(...)` para `data + n`, `'1.5' = 1` sem ANSI (Spark trunca para 1).
- `collect_list`/`collect_set` sem GROUP BY guardam os arrays de entrada (set deduplica pelo formato de linha do Arrow); janelas deslizantes continuam no acumulador com retract.
- Nomes: CAST aninhado aparece no nome como no Spark (`(CAST(id AS DOUBLE) / 3)`, `max((CAST(id AS INT) + 1))`); CAST de coluna no topo continua com o nome da coluna. Chamadas que só diferem no tipo do CAST (`max(CAST(id AS SMALLINT)), max(CAST(id AS TINYINT))`, em SQL, agregados ou janelas do DataFrame) davam erro de nome duplicado no DataFusion e agora rodam.
- `df.metadataColumn(nome)` com nome que não é `_metadata` dá `CANNOT_RESOLVE_DATAFRAME_COLUMN` como no Spark; nome de campo de struct em coluna duplicada sai `st.a`.
- Diferenças conhecidas pequenas: o Spark 4.3 falha com NullPointerException numa UDTF com `terminate` sobre partição vazia (nós pulamos a partição). Leitura Parquet com schema do usuário reinterpreta o valor físico como os updaters do Spark (int estreito com wrap, int↔date em dias, decimal INT32/INT64 pelo valor não escalado, decimal FLBA como bytes): valores iguais ao Spark em toda a matriz de tipos. Nome de campo de struct dentro de expressão maior sai `st.a` como no Spark (`st.a LIKE x%`, `upper(st.b)`, cadeias `o.in.z`, `_metadata.file_name`).

## O que ainda falta (confirmado no código)

| Prioridade | Ponto | Estado atual |
| --- | --- | --- |
| Desempenho (resultado igual) | Estado do streaming | `session_window` e agregações não decomponíveis (`collect_list`, `first`…) guardam as linhas de entrada até a sessão/janela fechar em vez de parciais por grupo: mesmo resultado do Spark, mais memória em janelas longas. |
| P2 (escala, resultado igual) | Python distribuído | `mapInPandas`/`mapInArrow`/RDD Python rodam em subprocessos paralelos no servidor Connect (como os núcleos do `local[*]`), não em executores remotos. |
| P2 | ML | 40 `collect().await` em `ml_command.rs`: treino e parte dos transforms coletam no driver. 163 registros `partial_native_rust`. |
| P2 | GraphX | Só execução local. |
| P2 | RDD | Sem diferença conhecida no diferencial RDD (88 + 17 + 16 casos contra `local[2]`); `saveAsHadoop*`/`saveAsSequenceFile`/`hadoopFile` dependem do plugin JVM. |
| P3 | Lateral correlacionado: limites | Fallback por valor de fora: padrão 10 mil valores distintos e 10 milhões de linhas por lado (DataFrame e SQL), ajustáveis por `SPARK_RUST_LATERAL_MAX_BINDINGS`/`_ROWS`/`_BYTES`/`_ARROW_BYTES`; acima disso erro (Spark não tem limite). Decorrelar em join tira o limite. |
| Plugin JVM (fica para o fim) | Hadoop/Scala | `saveAsHadoopFile`/`saveAsHadoopDataset` e demais `saveAsHadoop*`; invocar função de `CREATE FUNCTION ... AS 'classe'` (precisa de bridge e tipo de retorno); `CREATE TEMPORARY FUNCTION` com classe; Scala `foreach`/`foreachBatch` do streaming; listeners/callbacks Scala. |
| Dependente da JVM | JPEG YCCK | O Spark lê pelo ImageIO do JDK, que converte YCCK/CMYK com a gestão de cor do próprio JDK; a decodificação nativa fica a poucos níveis por canal (mediana 1–4) e igualdade exata exigiria reproduzir essa conversão do JDK. |

## Inventários (`compat/spark-4.3.0/*.csv`)

Contagem de status é documental, não percentual de paridade: DataFrame 212 (198 subsets testados após a auditoria de 2026-12-23); RDD 106 (95 testados, 5 pendentes, 2 não verificados, 4 ausentes — Hadoop/SequenceFile, plugin JVM); ML/Graph 163 parciais; funções SQL 573 e PySpark 568 com evidência mista; 325 providers DataFusion registrados.

## Correções de 2026-12-22 (tarde)

- `spark_partition_id()` devolve a partição real (antes sempre 0); coluna `SPARK_PARTITION_ID()`.
- `range()` sem `numPartitions` usa o número de cores (`defaultParallelism` do `local[*]`).
- `repartition(n)` distribui como o round-robin do Spark: cada partição de entrada ordenada pelo hash do `UnsafeRow`, início em `XORShiftRandom(id).nextInt(n)`. Conferido contra Spark com int, string, double, nulo e boolean.
- `limit(n)` sem filtro lê os mesmos arquivos do Spark (DataFusion não descarta arquivos por estatística antes da escolha).
- JSON com schema inferido decodifica o texto direto com arrow-json; volta ao caminho registro a registro em qualquer recusa (linha corrompida, tipo divergente).

## Streaming (2026-12-22, noite)

Todos conferidos com probes contra o Spark 4.3.0 (mesma saída por micro-batch):

- Janelas em streaming: deslizante, com offset e `session_window` (append, update, complete), além da tumbling; atraso e finalização por fim de janela; sessão de chave global e sessão em update falham com as mensagens do Spark.
- Watermark: descarte de atrasados só em operadores com estado pelo event time (`et <= watermark`); stateless, complete e chaves sem tempo mantêm as linhas; `processAllAvailable` roda o batch sem dados após o watermark avançar; falha da query vira `STREAM_FAILED` (`StreamingQueryException`).
- Stream-stream join (hash join simétrico): estado por lado, entradas atrasadas descartadas, eviction pelos limites da condição de tempo (`lt BETWEEN rt - x AND rt + y`, igualdade de tempo, `USING`), outer joins emitindo linhas sem par ao sair do estado, left semi emitindo na primeira correspondência; self-join com fontes independentes.
- `withColumn`/`withColumnRenamed`/`drop`/`toDF` sobre stream; tabela do sink memory existe vazia desde o início e aceita colunas com nome repetido.
- Agregação seguida de `select`/`where` em append e update; update sem agregação (stateless e `dropDuplicates`) funciona como append; complete sem agregação falha com a mensagem do Spark.
- Join como fonte do loop principal: agregação com janela sobre join (watermark global = mínimo dos lados), agregação sobre join em update, join em update; mensagens do Spark para join em complete e outer join em update.
- Batch: `drop(nome)` depois de join mantém colunas homônimas dos dois lados (antes erro de referência ambígua).
- Checkpoint de query com stream-stream join: estado dos lados (linhas, correspondências, watermarks) e offsets salvos; restart continua igual ao Spark (inner, left outer, agregação sobre join, sink parquet).
- Agregação com watermark em append grava em qualquer sink (parquet, console…), não só memory; restart com checkpoint conferido.
- Queda do servidor: `kill -9` antes, durante e depois do processamento de um trigger; servidor reiniciado e query retomada em sessão nova com o mesmo checkpoint dão a mesma saída parquet do Spark sem queda (dedup, janela, inner/left outer join, agregação sobre join). O fingerprint do checkpoint renumera os `plan_id` das expressões (antes uma query com `df.col` não retomava em outra sessão).
- Checkpoint em object storage (`s3a://`, `s3://`, `gs://`, `abfss://`): estado gravado como objeto; conferido com MinIO, checkpoint e sink parquet no S3, `kill -9` e retomada iguais ao Spark. Sem lock entre processos no object store (como o Spark: um escritor por checkpoint).
- Batch: `createDataFrame`/`toDF` com nomes de coluna repetidos (antes erro de schema).

## Cluster (2026-12-22, noite)

- `interrupt` em cluster: o cancelamento já chegava ao executor, mas o `range()` gerava linhas sem ceder ao runtime e a tarefa seguia até o fim. Agora o stream é cooperativo e o worker para logo após o interrupt (conferido: CPU do worker cai de 2 cores para 0).
- `range()` em cluster falhava sempre que o scheduler dava várias partições a uma tarefa ("cannot restrict `SparkRangeExec`"). O nó agora se restringe às partições globais da tarefa.
- Escrita com failover de master: saída local passa por `_temporary/<uuid>` e só entra no destino com o job inteiro concluído (como o protocolo de commit do Spark; append que falha não deixa arquivo parcial, igual ao Spark). Escrita que não alcançou o scheduler vai para o novo líder; escrita cortada no meio pela queda do líder roda de novo num staging novo. Conferido com dois masters e `kill -9` no líder durante a escrita: linhas certas, sem duplicata, sem `_temporary` sobrando, e a escrita seguinte na mesma sessão funciona. Object storage usa o mesmo staging (`_temporary/<uuid>/` promovido com rename); conferido com MinIO: append que falha não deixa nada visível nem `_temporary`.
- `partitionBy` com todas as colunas: `[ALL_PARTITION_COLUMNS_NOT_ALLOWED]` como `AnalysisException`, igual ao Spark (antes, erro interno do Arrow).
- `assert_true`: mensagem, nome de coluna e `SQLSTATE: P0001` iguais ao Spark (`'(id < 1)' is not true!`); `raise_error` ganhou o sufixo SQLSTATE.
- Join USING: cada lado mantém um nome ligado ao plan id (ou o `alias()` do usuário). `drop(b.v)`, `drop(a.v)`, `select(b.v, a.v)`, `where(b.v.isNull())` e `x.v`/`y.v` com alias batem com o Spark. `drop(b.k)` da chave escondida é no-op, como no Spark. `select(b.k)` em inner lê a chave de saída.
- `spark_partition_id()` em cluster: o nó lógico e o físico entram nos codecs do cluster (antes "LogicalExtensionCodec is not provided") e mantêm o número global da partição; resultado igual ao Spark.

## Benchmark (release, mediana de 3, segundos)

| Caso | Spark 4.3.0 | spark-rust |
| --- | --- | --- |
| range agg 50M | 0,84 | 0,42 |
| parquet filter+agg | 4,94 | 1,01 |
| join 10M×100k | 1,31 | 0,10 |
| sort top 2M | 2,12 | 0,06 |
| window 2M | 2,40 | 0,19 |
| distinct | 1,27 | 0,15 |
| CSV leitura+agg | 3,46 | 1,49 |
| JSON leitura+agg | 1,75 | 1,37 |
| parquet write 5M | 4,78 | 0,35 |
| UDF Python 200k | 2,09 | 0,37 |
| collect 1M | 5,33 | 4,79 |
| collect_set 1,5M itens (sem GROUP BY) | 0,59 | 0,20 |
| pico RSS (bench inteiro) | 2,4 GB | 1,3 GB |

`MALLOC_ARENA_MAX=4` (glibc) baixa o pico para 0,9 GB, com window ~45% mais lento; `MALLOC_ARENA_MAX=2` dobra o tempo do JSON. Padrão mantido.

## Streaming (2026-12-22, madrugada)

Conferido com probes contra o Spark 4.3.0:

- Estado incremental: count/sum/min/max/avg guardam parcial por grupo (não mais as linhas de entrada) em complete, update e append com watermark (janela de tempo ou event time cru); estado mesclado a cada trigger e salvo no checkpoint com o schema de saída; checkpoint antigo com linhas é convertido na retomada.
- `dropDuplicates` com coluna de event time evicta chaves abaixo do watermark (antes o estado crescia sem limite).
- Update mode aceita foreach, foreachBatch, console e dedup abaixo da agregação; agregação global em update reemite a linha no batch sem dados após o watermark avançar (como o Spark).
- `union`/`unionByName` de streams (2 ou mais), com agregação, janela em append/update e watermark global = mínimo dos lados; offsets de cada lado no checkpoint e restart iguais ao Spark.
- `limit(n)` em append emite no máximo n linhas na query toda (estado no checkpoint).
- Validações do Spark (AnalysisException, mesma mensagem): sort fora de complete agregado, limit em update, agregação distinta, agregação encadeada fora de append, outer/semi/anti join stream-static não suportados, intersect, except com stream à direita, union stream+batch, `collect`/`count`/`show` de DataFrame de streaming, file sink em update/complete (`STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE`), file sink sem checkpoint (`checkpointLocation must be specified…`), memory sink fora de complete recusando retomar checkpoint.
- `spark.sql.streaming.checkpointLocation` da sessão vira `<conf>/<queryName>` quando a query não passa `checkpointLocation`.

## Streaming (2026-12-22, fim da noite)

- File source: `maxFilesPerTrigger`, `latestFirst`, `fileNameOnly`, `cleanSource` (delete/archive com `sourceArchiveDir`, limpando os arquivos do batch anterior quando o próximo batch com dados começa); ordem por data de modificação.
- Fonte `rate-micro-batch` (`rowsPerBatch`, `startTimestamp`, `advanceMillisPerBatch`); `timestamp` de `rate`/`rate-micro-batch` agora é TimestampType (com fuso), como no Spark.
- `lastProgress`/`recentProgress` no formato do Spark: batchIds sequenciais, `durationMs` com as mesmas chaves, `eventTime` min/max/avg/watermark, `stateOperators` (`stateStoreSave`, `dedupe`, `dedupeWithinWatermark` com numRowsTotal/Updated/Removed), descrição de fonte (`FileStreamSource[file:…]`, `RateStreamV2[…]`, `RatePerMicroBatchStream[…]`) e sink (`MemorySink`, `ForeachBatchSink`…), offsets `{"logOffset":n}`.
- Batch sem dados: roda sempre que o watermark avança com operador com estado (agregação fora de complete, dedup), igual ao Spark; watermark nunca negativo. Substitui o replay específico de agregação global em update.
- `status`: `Initializing sources` → `Processing new data` → `Waiting for data to arrive` / `Stopped`; `explain()` devolve `== Physical Plan ==` (ou `No physical plan. Waiting for data.`).
- `foreachBatch` recebe também os batches vazios (sem dados), como no Spark.
- `input_file_name()`, `input_file_block_start()`/`_length()` e a coluna oculta `_metadata` (file_path, file_name, file_size, file_block_start, file_block_length, file_modification_time) em leitura de arquivo pela DataFrame API (select, withColumn, filter, groupBy, sort); acima de join com mais de uma fonte, `MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION` como no Spark.
- `input_file_name()`/`_metadata` também em streaming (file source).
- Saída em object storage (S3/GCS/ABFS): `part-NNNNN-<uuid>-c000<ext>` (`.c000` dentro de partições) e `_SUCCESS`, como no local.
- Codecs de texto: CSV/JSON/text leem e gravam `gzip`, `bzip2`, `deflate`, `lz4`, `snappy` (os três últimos no formato de blocos do Hadoop; arquivos cruzados Spark↔spark-rust conferidos), local e S3; `zstd` recusado com a mesma mensagem do Spark. Antes CSV/JSON comprimidos não eram lidos e o text só gravava gzip.
- `text` grava `part-00000-<uuid>-c000.txt[.codec]` e cria diretórios pais.
- LATERAL SQL: valores de fora entram como subquery escalar sobre a tabela da esquerda (nada de valor no texto SQL); limites de 10 milhões de linhas e 1 GiB por lado.
- Leitura de pasta do sink de arquivo do streaming também em ORC/text/avro pelo Connect e em SQL `parquet.\`dir\`` (json/csv/parquet/orc/text/avro): só os arquivos do `_spark_metadata`.
- `exceptAll` stream-estático em modo update como o Spark (RewriteExceptAll): +1/−1 por linha com o lado estático em todo micro-batch, contagem em estado, linha repetida pela contagem; checkpoint restaura o estado.
- `explain()`/`explain(True)` de query streaming mostram o plano da query sob `WriteToDataSourceV2 MicroBatchWrite[epoch: N]` (corpo do DataFusion, como o `explain` de batch; ids/codegen do Catalyst não se reproduzem).
- `AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION` (com linha/posição em SQL, `selectExpr` e `F.expr`) e `INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC`: agregação (fora de janela) com `rand`/`uuid`/`input_file_name`/`shuffle`/… no argumento ou no FILTER; antes executava (e `count(DISTINCT rand(1))` dava 1). Nome de coluna de `random(...)` é `rand(...)` como no Spark.
- `x.*`/`y.*` de outer join USING trazem a chave do próprio lado também com `filter`/`where`/`withColumn`/`orderBy`/`limit`/`select` entre o join e o `select`, como no Spark.
- Literais de string que, depois de resolvidos, têm barra antes de aspa ou duas aspas seguidas (`'\\'''`, `'a''''b'`) e identificadores com crase dupla voltam iguais quando o SQL é reimpresso da AST (patch em `vendor/sqlparser`); antes davam erro de sintaxe ou valor trocado. O fallback de LATERAL lê o texto já normalizado e não normaliza de novo; o lado esquerdo é lido com os limites aplicados durante a leitura.
- Leitura de pasta escrita pelo sink de arquivo do streaming (json/csv/parquet/xml pelo Connect) lê só os arquivos listados no `_spark_metadata` (última compactação e lotes seguintes), como o Spark: arquivos de um lote interrompido ficam de fora.
- `LATERAL` encadeado no mesmo FROM (o segundo lendo o primeiro, até três testados) e lado esquerdo com várias tabelas (`t JOIN u ON ..., LATERAL (...)`, `t, u, LATERAL (...)`), com `*`, `A.*` e `X.*`, como o Spark.
- Join USING outer (`full`/`left`/`right`): `x.*`/`y.*` trazem a chave própria daquele lado (nula quando sem par), como o Spark. `select('*')` de join com nomes repetidos (`v` dos dois lados) e a mesma coluna com e sem qualificador (`select('x.k', 'k')`, `select('y.*', 'k')`) saem como no Spark; referência ambígua em `filter("...")` dá `AMBIGUOUS_REFERENCE` com `line/pos`.
- `input_file_name()` em SQL sobre temp view criada de `spark.read.json/parquet/orc/text(path)` sem opções; `_metadata` pela view dá erro como no Spark. Pico de RSS do servidor release nos 11 casos do benchmark: 95–591 MB (Spark JVM ~2,5 GB).
- Leitor JSON local (release, 47 MB, 1,2M linhas): leitura+agregação 0,63 s contra 1,93 s do Spark (antes 2,97 s); com schema do usuário 0,63 s contra 1,38 s (antes 5,0 s); só schema 0,33 s contra 0,56 s. CSV leitura+agregação 1,34 s contra 3,73 s. Inferência direto do texto, caminho rápido do arrow-json também com schema do usuário quando todo valor cabe no tipo, uma tarefa por thread a partir de 4 MB. Chave repetida num objeto (sem diferenciar maiúsculas) dá `COLUMN_ALREADY_EXISTS` como o Spark.
- `input_file_name()`, `input_file_block_start/length()` e `_metadata` em SQL: `FROM json.\`path\`` (e parquet/orc/text/avro) e tabelas de catálogo de arquivos locais leem arquivo por arquivo com as colunas ocultas; `*` não as mostra; `input_file_name()` com duas fontes dá `MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION` com `line/pos` como o Spark.
- `input_file_name()` em SQL também sobre tabela de catálogo CSV (header), particionada (`saveAsTable(partitionBy)`), com `path`/`compression` nas opções e sobre temp view de leitura com opções (CSV etc.); `FROM parquet.\`dir\`` particionado (pasta `k=v` e saída de sink particionado com `_spark_metadata`) por arquivo. `compression`/`codec` ignorados na leitura como no Spark.
- `input_file_name()`/`input_file_block_*()` em object storage (s3a/gs/abfs, testado em MinIO): DataFrame, temp view, `FROM parquet.\`s3a://...\`` e tabela de catálogo com LOCATION remota; valor é a URI do objeto como no Spark; leitura particionada (`k=v`) junta valores de partição por arquivo e `_metadata` em `FROM parquet.\`s3a://...\`` resolve. Nomes de coluna em SQL reescrito (`input_file_name()`, `_metadata.file_size` → `file_size`, `(_metadata.file_size > 0)`) como no Spark.
- `INSERT INTO` tabela CSV com `LOCATION` (opção `path` guardada) e opções só de leitura na tabela: escrita ignora como o Spark (antes "native CSV writer does not support options: path").
- RDD `collectWithJobGroup` (FutureWarning + collect), `getResourceProfile` e `withResources` como o Spark em modo local (registra o perfil e recusa com o texto do `SparkException`).
- RDD com o layout do Spark: `parallelize` fatia como o PySpark, `partitionBy`/shuffles põem cada chave na partição `portable_hash % n` (chaves de posicionamento murmur3 + ordem estável), `repartition`/`coalesce(shuffle=True)` distribuem lotes de 10 a partir de `XORShiftRandom(índice).nextInt(n)` e `coalesce` sem shuffle junta faixas contíguas. Família de shuffle no estilo PySpark (`combineByKey`, `groupByKey`, `join`s, `cogroup`, `subtract`, `intersection`, `distinct`) e novos `stats`/`stdev`/`variance`/`histogram`, `sample`/`takeSample`/`randomSplit`/`sampleByKey`, `zip`, `zipWithUniqueId`, `treeAggregate`/`treeReduce`, `groupBy`, `lookup`, `pipe`, `*Approx`, `countApproxDistinct` (HyperLogLog++ do stream-lib, mesmas tabelas e estimativas), `barrier()` com `BarrierTaskContext` (`barrier`/`allGather` entre workers do servidor; erro de slots do Spark acima de `defaultParallelism`) e ~40 métodos do `SparkContext` (tags/grupos de job, propriedades locais, `runJob`, `binaryFiles`/`binaryRecords`, `addFile`/`addPyFile`/`addArchive`). Workers Python usam `PYTHONHASHSEED=0` como o PySpark.
- Partições Python (`mapInPandas`/`mapInArrow`/RDD) rodam em paralelo no servidor (`SPARK_RUST_PYTHON_WORKERS`, padrão núcleos entre 2 e 4), ordem de saída preservada.
- Fonte `binaryFile` (DataFrame e `` binaryFile.`path` `` em SQL): esquema, ordem de varredura (maiores primeiro), arquivos vazios ignorados, `pathGlobFilter`/`recursiveFileLookup`, partições `k=v`, erro do esquema do usuário (`IllegalArgumentException`) e escrita recusada (`WRITE_FOR_BINARY_SOURCE`). Diferença restante: o Spark valida o esquema do usuário só na execução, então uma consulta com coluna inexistente sobre esquema errado mostra antes o erro de análise.
- `CONFLICTING_DIRECTORY_STRUCTURES` para diretórios de tabela com partições `k=v` ao lado de subdiretórios comuns (parquet, csv, json, text, orc, avro, xml, binaryFile); `text` ignora subdiretórios sem partição, como o Spark.
- JSON inferido com `spark.sql.caseSensitive=false`: nomes que só diferem em caixa entre registros viram um campo (o primeiro nome visto) quando os tipos combinam; struct/tipo incompatível dá `COLUMN_ALREADY_EXISTS` como no Spark.
- `UNRESOLVED_COLUMN.WITHOUT_SUGGESTION` com dois espaços antes de `SQLSTATE` (texto do Spark); `line/pos` ignora `t.k` qualificado ao buscar `k`.
- Diferencial dos exemplos de funções SQL (`DESCRIBE FUNCTION EXTENDED`): 574/574 funções iguais, 1263 exemplos iguais, 33 não determinísticos, 11 erro dos dois lados, nenhuma divergência. Corrigidos: `session_window` com gap por linha (`CASE ... THEN '5 minutes'`); `spark_partition_id()` dentro de subquery (o renome quebrava a referência do pai); `CAST(variant null AS STRING)` é NULL; o harness liga `spark.sql.timeType.enabled` como o lado Spark.
- Sink de arquivo do streaming como o Spark: `part-00000-<uuid>-c000.snappy.parquet` (`.c000` em partições; uuid fixo por lote, então o replay sobrescreve), log `_spark_metadata/<lote>` (`v1` + uma entrada JSON por arquivo, `<lote>.compact` a cada 10 lotes) no lugar do marcador próprio, sem `_SUCCESS`; parquet do sink em snappy. Todo lote entra no log, também sem linhas (o leitor do Spark exige log sem lacunas); entrada do lote de outra query no mesmo diretório é erro, sem sobrescrever. O Spark lê a saída do spark-rust e vice-versa.
- Nomes: `count(*)` sai `count(1)` também em `selectExpr`/`F.expr` e em janela (`count(1) OVER (...)`); `FILTER (WHERE ...)` com o nome do Spark; SQL com `count(*)` e `count(1)` juntos não falha mais com nome duplicado.
- Subquery escalar correlacionada não-equi com `count(1)` devolvia 1 (em vez de 0) para linha sem correspondência; corrigido.
- Leitura de codecs Hadoop: cópia temporária privada (removida ao fim, também em erro) e limite total de 4 GiB descomprimidos.
- LATERAL correlacionado: `lateralJoin` (DataFrame) sem limite de linhas (cache por valor de fora, só limite de 10 mil valores distintos); SQL `LATERAL (subquery)` que o DataFusion não decorrela (LIMIT, agregação não-equi, coluna de fora no select, LEFT JOIN sem ON, referência sem qualificador, CTE) roda por valor de fora e bate com o Spark.
- `from_avro`: `enableStableIdentifiersForUnionType`/`stableIdentifierPrefixForUnionType` (membros `member_int`, `member_<record>`…) e demais opções ignoradas como no Spark (antes recusadas).
- Join USING encadeado (`a.join(b,"k").join(c,"k")` com `v` nos três) e `y.*` depois de inner join USING iguais ao Spark; referência ambígua dá `AMBIGUOUS_REFERENCE`.
- Agregação encadeada em append (agregação externa agrupando pela janela/event time da interna, como no Spark; sem isso, `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION`) e join stream-static acima de agregação com watermark.
- `subtract`/`except` stream-static vira anti join + agregação como no Spark (update funciona; append falha em runtime com `UNSUPPORTED_STREAMING_OPERATOR_WITHOUT_WATERMARK`, também para `exceptAll`).
- `dropDuplicates` acima de agregação em complete/update/append deduplica a saída da agregação entre batches; batch complete sem linhas esvazia o memory sink.

