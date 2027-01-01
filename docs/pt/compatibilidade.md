**Português** | [English](../en/compatibility.md)

# Compatibilidade com o Apache Spark 4.3.0 e benchmarks

O Apache Spark 4.3.0 é o alvo fixo de paridade: mesmos resultados, nomes de
coluna, tipos e protocolo Spark Connect. Esse é o objetivo, não uma declaração
de paridade total. O registro da auditoria função por função está em
[spark-4.3-compatibility.md](../spark-4.3-compatibility.md) e os inventários em
[`compat/spark-4.3.0`](../../compat/spark-4.3.0/SOURCES.md).

## Comparação lado a lado

As 24 consultas abaixo são uma checagem de fumaça de SQL/Connect. Elas não
certificam as 573 funções SQL, as 568 funções PySpark nem todas as APIs
DataFrame, RDD, MLlib e GraphX. Os inventários distinguem subconjuntos testados,
suporte parcial, ausência de evidência e runtime externo.

As mesmas 24 consultas (aritmética, nulos, strings, datas, matemática,
agregações, ordinais no `GROUP BY`, `HAVING`, joins, janelas, CTEs, `CASE`,
arrays, structs, `LATERAL VIEW explode`, casts, decimais, `DISTINCT`, ordenação,
`UNION`, JSON, hashes, `typeof`) rodaram no Spark 4.3.0 e no spark-rust via
PySpark Connect:

| | Resultado |
|---|---|
| Mesmos valores | 24 / 24 (`stddev` difere no 16º dígito significativo, pela ordem da soma em ponto flutuante) |
| Mesmos nomes de coluna | 24 / 24 (inclusive nomes repetidos, como `SELECT typeof(1), typeof(1L)`) |

Os bugs que essa comparação encontrou foram corrigidos e ganharam testes:
divisão inteira voltando como `INT` pelo Connect, `range()` dentro de `UNION`,
acesso a campo de resultado de função (`struct(1, 2).col1`, `from_json(..).x`),
`round(2.5)` retornando `3.0` em vez do decimal `3`, `where("a = 2")` e
`F.expr(..)` fora do `select`, e vários nomes de coluna.

## Benchmark com recursos iguais

Cada engine rodou com os mesmos limites: **4 núcleos de CPU**
(`taskset -c 0-3`) e **3 GB de memória** (cgroup `MemoryMax=3G`), num Intel
Core i7-6820HQ. Spark 4.3.0 em `local[4]` com `--driver-memory 2g` e
`spark.sql.shuffle.partitions=4`; DuckDB 2.0.1 (Cyanoptera) com `threads=4` e
`memory_limit=3GB`; spark-rust em build release no modo local (4 partições,
seguindo o limite de CPU), consultado pelo PySpark via Spark Connect. Cada valor é a mediana de 5 execuções após um aquecimento (3 execuções na carga Big Data Parquet de 100M linhas); os resultados foram idênticos nos três motores (18/18).

### Consultas sobre `range()`

| Consulta | Spark 4.3.0 (ms) | spark-rust `v1.0.1` (ms) | DuckDB 2.0.1 (ms) |
|---|---:|---:|---:|
| agregação, 10M linhas | 177,1 | **25,5** | 30,1 |
| `GROUP BY` 1.000 chaves, 10M linhas | 242,8 | **39,8** | 110,8 |
| `GROUP BY` 1M chaves, 10M linhas | 1.234,5 | **198,4** | 561,9 |
| join 5M × 1,7M | 967,1 | **63,7** | 213,4 |
| `count(DISTINCT)`, 10M linhas | 286,8 | **64,1** | 201,4 |
| ordenação 10M, `LIMIT 5` | 315,8 | **33,7** | 109,8 |
| janela `row_number()`, 2M linhas | 279,3 | **140,5** | 182,9 |
| `concat` + `LIKE` em strings, 5M linhas | 287,2 | **81,3** | 254,0 |
| CTE + filtro, 20M linhas | 64,6 | **40,5** | 114,0 |
| agregação, 50M linhas | 126,1 | **78,9** | 122,7 |

### Consultas em arquivos Parquet (5M linhas, Snappy)

Arquivos Parquet pré-gerados em disco (4 arquivos `fact` de 1,25M linhas + `dim` de 100k linhas), com o mesmo limite de 4 núcleos e 3 GB de memória:

| Cenário | Spark 4.3.0 | spark-rust `v1.0.1` | DuckDB 2.0.1 |
|---|---:|---:|---:|
| Parquet filtro + `GROUP BY` 1.000 chaves, 5M linhas | 279,9 ms | 34,8 ms | **33,3 ms** |
| Parquet join 5M × 100k + agregação | 258,6 ms | **36,9 ms** | 59,5 ms |
| Parquet ordenação 5M, `LIMIT 10` | 244,2 ms | **11,7 ms** | 30,1 ms |
| escrita Parquet 5M linhas (Snappy) | 556,7 ms | **111,5 ms** | 312,5 ms |

### Carga Big Data Parquet (100M linhas, 32 arquivos, ~2,2 GB em disco) e pico de memória

Dataset estrela multi-arquivo Parquet Snappy (`fact_100m`: 32 arquivos × 3,125M linhas; `dim_store`: 1.000 linhas; `dim_cat`: 50 linhas), processado em streaming dentro do mesmo limite de **4 núcleos / 3 GB de RAM**:

| Cenário | Spark 4.3.0 | spark-rust `v1.0.1` | DuckDB 2.0.1 |
|---|---:|---:|---:|
| BigData 100M Parquet filtro + `GROUP BY` 5k chaves | 1.882,3 ms | **469,8 ms** | 636,6 ms |
| BigData 100M Parquet join estrela 3 tabelas + agg | 5.233,1 ms | **562,1 ms** | 913,8 ms |
| BigData 100M Parquet filtro + ordenação Top-20 | 3.106,7 ms | **166,1 ms** | 917,9 ms |
| BigData 100M ETL scan → escrita 50M Parquet | 9.241,7 ms | **2.198,4 ms** | 2.290,3 ms |
| Pico de memória RSS (`VmHWM`, suíte de 18 consultas) | 2.661,2 MB | **457,4 MB** | 400,8 MB |

Como ler:

- O spark-rust (`--release` com Thin LTO, release `v1.0.1`, incluindo `SparkFusedInt32PairAggExec` e `SparkFusedStarJoinAggExec`) foi o mais rápido em **18 de 18 consultas** frente ao Apache Spark 4.3.0 (**1,59×** até **20,82×** em Top-N sobre Parquet e **18,71×** em Big Data 100M Top-20) e em **17 de 18 consultas** frente ao DuckDB 2.0.1 (**10 de 10** em `range()`, **3 de 4** em Parquet 5M — a 1,5 ms incluindo gRPC Connect em `p01` — e **4 de 4** na carga **Big Data Parquet de 100M linhas**, até **5,53×** mais rápido), consumindo **5,8× menos RAM de pico** que o Spark (`457,4 MB` vs. `2.661,2 MB`).
- Script reproduzível e SQL exato das 18 consultas: [`tools/bench/run_benchmark.py`](../../tools/bench/run_benchmark.py) e [`tools/bench/run.sh`](../../tools/bench/run.sh) (`BIGDATA=1 BIGDATA_ROWS=100000000 tools/bench/run.sh`; nota: `q01` roda primeiro e inclui `avg(id)`, enquanto `q10` roda depois com JIT da JVM aquecido e sem `avg(id)`, e `q09` filtra 1/7 das linhas antes de agregar). Veja [CHANGELOG.md](../../CHANGELOG.md) para a lista completa de mudanças da `v1.0.1`.
- Os números do spark-rust incluem a ida e volta do Spark Connect e a
  transferência Arrow; Spark e DuckDB rodaram no próprio processo.
- É um notebook com dados gerados: use para ordem de grandeza, não como
  benchmark formal.

## Funções Avro e Protobuf

`from_avro`, `to_avro`, `schema_of_avro`, `from_protobuf` e `to_protobuf` são
nativas (o Spark precisa dos pacotes spark-avro / spark-protobuf) e foram
conferidas contra o Spark 4.3.0 com esses pacotes: mesmos bytes, tipos e
mensagens de erro. Os tipos Protobuf vêm de um descriptor set em arquivo ou
binário (`protoc --include_imports --descriptor_set_out=...`); classes Java
de mensagem não estão disponíveis. `to_avro` sem schema explícito preserva a nulidade exata de colunas nuláveis e emite bytes idênticos ao Spark 4.3.0 também para literais e expressões constantes não-nuláveis (`1`, `'x'`, `named_struct`, `array`, `map` — 6/6 conferidos byte a byte contra o Spark 4.3.0). Leitores e escritores de arquivo aceitam `avroSchema` e `avroSchemaUrl` (caminho local, `file:`, `http://` e `https://`, com suporte a CA customizada via `SPARK_RUST_AVRO_SCHEMA_CA_CERT` ou `SSL_CERT_FILE`). Todos os 6 codecs (`uncompressed`, `deflate`, `snappy`, `zstandard`, `xz`, `bzip2`), `positionalFieldMatching`, `recordName`/`recordNamespace`, `avroSchemaUrl` (`file://`, `http://` e `https://` com TLS real) com promoção `INT`→`BIGINT` e defaults de leitor, além de escrita/leitura particionada (`day=2026`, `basePath`) em disco local e em object store real (MinIO `s3://`), foram validados ao vivo contra o Spark 4.3.0.
Valores Protobuf `Any` têm todos os Google Well-Known Types (`Timestamp`, `Duration`, `Any`, `Empty` e os 9 wrappers primitivos) registrados automaticamente em `Descriptors::load`, mesmo quando ausentes do descriptor set do usuário; URLs desconhecidas falham com `MALFORMED_PROTOBUF_MESSAGE`, como no Spark 4.3.0. Mensagens Protobuf recursivas falham
com `RECURSIVE_PROTOBUF_SCHEMA`, como no padrão do Spark. Arquivos de
descriptor precisam ser arquivos comuns de até 16 MiB; descriptors com
referências que não resolvem são recusados, e uma mensagem pode expandir para
no máximo 100.000 campos.

## Collations Unicode

O motor usa ICU4X para as chaves de ordenação Unicode e os tailorings de locale.
Na sonda ampla `p127` contra o Apache Spark 4.3.0 (20 collations × 42 palavras + 14 expressões: `UNICODE`, `UNICODE_CI`, `UNICODE_AI`, `UNICODE_CI_AI`, `UTF8_LCASE`, `de`, `de_CI`, `sv`, `sv_CI_AI`, `tr`, `tr_CI`, `es`, `da`, `fr_CI`, `en_US`, `sr_Cyrl`, `zh`, `ja_CI`, `lt`, `is`), **todas as 20 ordenações, `UNICODE_AI COUNT(DISTINCT)` (`28/28`) e todas as 14 expressões** (`ﬁ = fi`, `ß != ss` em `de_CI` e `UNICODE_AI`, `tr_CI`, `contains`, `replace`, `startswith`, `instr`, `en_USA`, erro de `locate`) coincidem 100% com o Spark 4.3.0. Como o Spark usa ICU4J e o projeto usa ICU4X, diferenças pontuais de tabela entre versões ICU podem existir fora da matriz auditada.

## Diferenças conhecidas

- **Spark Connect 4.3.0** cobre planos ZSTD, execuções reanexáveis, análise de schema e arquivos, catálogo, Python Data Source API (batch e streaming via `DataSource.streamReader`/`simpleStreamReader` com `initialOffset`/`latestOffset`/`partitions`/`read`/`commit(end)` e retomada de checkpoint) e os nove subcomandos de Pipelines. `sameSemantics` passou 5/5 na matriz Spark 4.3.0 e canonicaliza inclusive `Drop`/`WithColumnsRenamed`/`Repartition`/`Sample` com fallback para o plano lógico normalizado do DataFusion; `semanticHash` gera um valor estável entre processos para planos determinísticos usando SHA-256 (o inteiro exato do `hashCode` interno do Catalyst não é contrato público). `ExecuteExternalCommand` usa o [plugin JVM](jvm-legado.md).
- **Structured Streaming** suporta watermarks, janelas tumbling/sliding/session, stream-stream joins (inner/outer/semi) inclusive compostos com `dropDuplicates` e agregações com janela e watermark em modo `append` (mantendo a rejeição `[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION]` para agregações sem watermark em `append`), Python `DataSource.streamReader` com offsets em checkpoint e retomada resiliente de `commit(end)` pendente após queda entre checkpoint e commit (validado ao vivo sem perda nem duplicação), e checkpoints em disco local e object storage. Os triggers `Continuous` e `RealTime` executam sobre o loop de microbatch (o próprio Real-Time Mode do Spark 4.3.0 restringe-se a Kafka).
- **Failover de escrita** usa o protocolo em duas fases com fencing e heartbeat de lease do `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`): lock exclusivo com lease e geração (`O_CREAT|O_EXCL` em disco local, `PutMode::Create` em object store), heartbeat automático mantido ativo durante toda a geração de staging, backup, promoção e commit (`promote_and_commit_with_heartbeat`), manifesto `.pending.json` em fases (`BackingUp` vs. `Promoting`, impedindo que uma queda durante o backup apague arquivo antigo colidente), promoção não-destrutiva (`hard_link`/`create_new` local e `rename_relative_if_not_exists` com fallback `If-None-Match: *` em S3/MinIO), `<commit_id>.json` registrando tanto `files` quanto `success_files` (permitindo recuperação idempotente de `_SUCCESS` e limpeza de tentativa vencida via `cleanup_fenced_promoted_after_commit` que emite zero `DELETE`s enquanto outro writer estiver ativo e só remove órfãos estritamente disjuntos do conjunto `files` do vencedor — eliminando a corrida check-then-delete mesmo em S3/MinIO sem `DELETE If-Match`), e `SaveMode::Overwrite` reversível com backup + restauração que conserva o backup em caso de falha de rollback tanto no ledger quanto em object storage sem ledger (`object_store_swap_overwrite`); no disco local sem ledger, `swap_local_overwrite_dir` usa staging + backup com rollback automático (já mais seguro que o `fs.delete` não-atômico do Apache Spark), e informar `commitId` garante recuperação completa de queda (validado em **20/20** `write_commit_ledger_tests`, `write_overwrite_safety_tests` no Connect e MinIO `s3://` real com substituição concorrente).
- **Python em cluster**: `RelType::MapPartitions` (`mapInPandas`/`mapInArrow`) é traduzido diretamente para `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` → `PythonMapPartitionsExec` no plano DataFusion/Ballista, com `LogicalNodeCodec`, `PhysicalNodeCodec` (HMAC-SHA256) e `PartitionSlicer` (preservando `SPARK_RUST_PARTITION_ID` global entre workers) registrados em `connect`, `master` e `worker`, além de codecs lógicos para `SortWithinPartitions`, `KeptSort`, `SparkLocalScan` e `MemTable` multi-partição. Validado em cluster multi-host Docker (4 containers independentes em rede isolada: `sr-master`, `sr-worker-1`, `sr-worker-2`, `sr-connect`), executando `mapInPandas` nos dois workers (`pids=0..7`), `cartesian` com acumuladores exatos e `docker kill -s SIGKILL sr-worker-2` no meio da execução com reescalonamento automático e resultado idêntico (`40/40` linhas, acumuladores `210/210`), e revalidado no commit `4be1e08` com todos os planos pós-`a865a10` (`p01` Parquet filtro + `GROUP BY`, `GROUP BY` 40k chaves, escrita Parquet Snappy, `cartesian` e `saveAsTextFile`).
- **MLlib** processa partições em streaming paralelo para `LinearRegression` (incluindo `weightCol`, conferido até `3,91e-14` contra o Spark 4.3.0 nas 8 combinações de `fitIntercept`/`standardization`/`regParam`), `KMeans` e `NaiveBayes`; estimadores secundários ainda materializam partições no driver. A persistência Parquet bidirecional Spark 4.3.0 ↔ `spark-rust` foi validada ao vivo em **13/13 modelos** (`LinearRegression`, `LogisticRegression`, `LinearSVC`, `KMeans`, `NaiveBayes`, `StandardScaler`, `MaxAbsScaler`, `MinMaxScaler`, `PCA`, `StringIndexer`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GeneralizedLinearRegression`).
- **GraphX** tem runtime distribuído BSP/Pregel sobre TCP com suporte a endereços multi-host (`TcpBspCluster::bind_hosts`), timeouts de `accept`/leitura para detecção de queda de peer, placement round-robin a partir de workers do scheduler (`TcpBspCluster::from_scheduler_workers` / `plan_cluster_placement`) e recuperação tolerante a falhas via checkpoints de superstep (`distributed_pregel_fault_tolerant`, **5/5** testes unitários + validação multi-host em **3 containers Docker independentes** com queda de worker no superstep 2, rollback de checkpoint e convergência exata de `12/12` vértices).
- **SQL e formatos**: subconsultas `IN`/`NOT IN` multi-valor (`F.struct("a","b").isin(s2.select("x","y"))`) suportam 3VL exato para `NULL`s e emitem `[DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH]` em aridade divergente; `LateralJoin` aceita subconsultas aninhadas (`Scalar`, `In`, `Exists`) e o fallback de `LATERAL` usa `SPARK_RUST_LATERAL_MAX_BINDINGS` (padrão 10.000) como limite de cache em memória (com evicção na saturação, sem erro acima de 10 mil valores externos distintos; validado ao vivo com 15 valores distintos e `MAX_BINDINGS=3`). `to_avro` sem schema coincide byte a byte com o Spark 4.3.0 inclusive em literais (6/6), e leitura/escrita Avro particionada em MinIO S3 real com `avroSchemaUrl` HTTPS foi validada ao vivo contra o Spark 4.3.0. O formato **AI-Lake (`format("ailake")`)** suporta leitura e escrita completas via Spark Connect (`SaveMode` `overwrite`/`append`/`error`/`ignore`), arquivos únicos e diretórios multi-arquivo em disco local e object storage (`s3://`, `gs://`, `abfss://`, `oci://`), opções de armazenamento/índice (`embeddingColumn`, `metric`, `precision` `f32`/`f16`/`i8`, `preNormalize`, `hnswM`, `hnswEfConstruction`, `keepRawForReranking`, `indexType`, `includeEmbeddings`) e busca vetorial kNN multi-arquivo via opções de leitura (`queryVector`/`k`/`ef`) ou pela função de tabela SQL `ailake_search(path, query_vector [, k [, ef [, column [, include_embeddings]]]])` (validado em **5/5** `native_sql_ailake_compat` + **5/5** checks ao vivo via PySpark Connect e MinIO `s3://` real). O writer Parquet paralelo usa `tokio::task::JoinSet` com cancelamento (`abort_all`) e espera das partições irmãs antes de propagar erro (`5/5` `spark_parquet_write`). A contagem de `COUNT(DISTINCT)` em `UNICODE_AI` agora também coincide com o Spark 4.3.0 (`28/28`).
- **RDD**: no adaptador Python (`python/spark_rust_rdd.py`), `cartesian` executa de forma distribuída em chunks limitados (sem `.collect()` no driver, sem fallback `crossJoin`), com spill automático para disco via `SpooledTemporaryFile` em partições grandes/desbalanceadas (`SPARK_RUST_CARTESIAN_SPILL_BYTES`, padrão `4 MiB`) e cache único de descoberta de partições desconhecidas liberado explicitamente em `unpersist()` e via `weakref.finalize`, preservando `P_l * P_r` partições, reavaliação por elemento/partição e atalho para esquerda vazia; `saveAsTextFile` usa `write_text_rdd_with_options` em streaming por partição tanto em disco local quanto em object storage remoto (`RemoteTextPartUploader` com `put_multipart` em chunks de 5 MiB em todos os 7 codecs — `uncompressed`, `gzip`, `bzip2`, `deflate`, `snappy`, `lz4` via `HadoopBlockWriter` em blocos de 256 KiB e `zstd` — além de prefixo de staging remoto e guardas `Drop` contra cancelamento abrupto e rollback completo em qualquer erro tardio), preservando exatamente 1 arquivo `part-00000..part-(N-1)` por partição (incluindo partições vazias, `emptyRDD` e `NativeSession::read_batches` preservando partições explícitas sob volume) e verificando existência prévia sem disparar acumuladores — validado nos testes versionados `test_spark_rust_rdd_cartesian_accumulators.py`, `test_spark_rust_rdd_save_text_accumulators.py`, `test_spark_rust_rdd_lineage.py`, spill forçado de `cartesian`, ações repetidas + `unpersist()`, e **MinIO `s3://` real** (erro tardio com zero sobras, multipart > 5 MiB plain/gzip e streaming `deflate`/`snappy`/`lz4`). No `engine-rdd`, `PySparkHashProfile::configured()` permite selecionar o perfil CPython globalmente via `SPARK_RUST_PYSPARK_HASH_PROFILE=auto|siphash13|siphash24` (mantendo `SipHash24` como padrão para retrocompatibilidade com fixtures Python 3.10), além de `PySparkAutoPartitioner`.
- **Regressão consolidada até a release `v1.0.1`**: **655/655** testes Rust em 91 suítes + **0 warnings de compilação** em todo o workspace + integração ao vivo em **MinIO `s3://` real**, recuperação de queda antes de `commit(end)` na Python Data Source de streaming, testes Python RDD versionados, spill forçado de `cartesian` (`4 KiB`), sondas diferenciais da `v1.0.1` (11/11 escritores CSV e JSON idênticos byte-a-byte ao Spark, coerção de retorno em `@udf` Arrow, `parse_json` com chaves duplicadas, `LATERAL variant_explode` não-anulável, `VALUES ... PIVOT/UNPIVOT`, opções XML, `DATETIME_WEEK_BASED_PATTERN`, `format_string`), smoke de empacotamento com binário unificado `spark-rust-bin` e a suíte Big Data de 18 consultas / 100M linhas — 100% verdes.
- **Diferenças arquiteturais aceitas**: `EXPLAIN` descreve os operadores do DataFusion em vez de Catalyst/codegen JVM; ordem das linhas sem `ORDER BY` é própria e estável; collations Unicode usam ICU4X (Spark usa ICU4J).

- As APIs `SparkContext`/RDD não fazem parte do Spark Connect.
  `python/spark_rust_rdd.py` cobre a parte comum sobre DataFrames
  (`import spark_rust_rdd; spark_rust_rdd.install()` dá `spark.sparkContext`
  e `df.rdd`): `parallelize`, `textFile`, `broadcast`, `map`/`flatMap`/
  `filter`/`mapPartitions`, `reduceByKey`/`groupByKey`/`aggregateByKey`,
  joins, `distinct`, `sortBy`, `collect`/`count`/`reduce`/`take`, `toDF` e
  outros, implementados via `mapInPandas`, além de acumuladores
  (`sc.accumulator`, `AccumulatorParam` próprio), `partitionBy` com função de
  partição própria e `sortBy` distribuído por faixas. O adaptador Python e o
  motor RDD nativo Rust se sobrepõem, mas não são certificados em toda a
  superfície: o catálogo RDD marca 102 de 106 entradas como subconjunto local
  testado; quatro writers Hadoop genéricos têm subset testado somente pelo
  plugin JVM e não fazem parte do suporte nativo de `engine-rdd`. O motor Rust
  já inclui `mapPartitionsWithIndex`, `zipWithIndex`,
  `saveAsTextFile` e caminhos locais específicos para SequenceFile/Pickle. Os
  formatos Hadoop do adaptador Python (`saveAsHadoopFile`,
  `saveAsNewAPIHadoopFile`, `saveAsSequenceFile`, `saveAs*HadoopDataset`,
  `hadoopFile`, `newAPIHadoopFile`, `sequenceFile`, `*HadoopRDD`) rodam no
  [bridge JVM](jvm-legado.md) com as classes Hadoop do Spark. `zipWithIndex` do adaptador
  Python consulta contagens no driver; isso é separado da implementação Rust.
  Os resultados chegam ao cliente como dados simples (tipos nativos, `Row`,
  `Decimal`, datas), nunca por pickle, então um servidor malicioso não executa
  código no cliente; outras classes exigem `install(trust_server=True)`, que
  as devolve por pickle. O suporte além dos subconjuntos documentados exige
  auditoria, workers ou [código JVM legado](jvm-legado.md), conforme a API.

## Próximos passos (`v1.1+`)

- **Leitura distribuída de texto remoto nos workers**: serializar a leitura de
  texto remoto em modo linha (`SparkRemoteTextExec`) pelos codecs lógico e
  físico do Ballista para que partições `s3://`, `gs://`, `abfss://` e `oci://`
  sejam lidas diretamente nos workers do cluster em vez de passarem pelo
  driver.
- **Treinamento distribuído para estimadores secundários de MLlib**: estender o
  treinamento em streaming paralelo por partição (já presente em
  `LinearRegression` com `weightCol`, `KMeans` e `NaiveBayes`) para estimadores
  de 1 passada (`StandardScaler`, `MinMaxScaler`, `MaxAbsScaler`, `PCA`,
  `StringIndexer`, `Imputer`, `CountVectorizer`, `IDF`), modelos iterativos
  L-BFGS/IRLS (`LogisticRegression`, `LinearSVC`, `GeneralizedLinearRegression`)
  e estimadores de árvores/ALS/LDA.
- **Runtime contínuo dedicado para triggers `Continuous` e `RealTime`**:
  adicionar tarefas de longa duração por partição com checkpoint assíncrono por
  barreiras de época (e suporte nativo a Kafka) para os triggers `Continuous` e
  `RealTime` do Structured Streaming além do loop atual de microbatch.
