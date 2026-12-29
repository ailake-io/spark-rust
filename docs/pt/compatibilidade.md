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
seguindo o limite de CPU), consultado pelo PySpark via Spark Connect. Cada
valor é a mediana de 5 execuções após um aquecimento; os resultados foram
idênticos nos três (14/14).

### Consultas sobre `range()`

| Consulta | Spark 4.3.0 (ms) | spark-rust (ms) | DuckDB 2.0.1 (ms) |
|---|---:|---:|---:|
| agregação, 10M linhas | 152,9 | **24,8** | 32,6 |
| `GROUP BY` 1.000 chaves, 10M linhas | 270,6 | **41,1** | 119,9 |
| `GROUP BY` 1M chaves, 10M linhas | 1.267,3 | **203,0** | 588,9 |
| join 5M × 1,7M | 1.008,5 | **64,7** | 240,3 |
| `count(DISTINCT)`, 10M linhas | 302,4 | **64,0** | 259,0 |
| ordenação 10M, `LIMIT 5` | 274,3 | **33,1** | 124,2 |
| janela `row_number()`, 2M linhas | 303,4 | **143,4** | 188,2 |
| `concat` + `LIKE` em strings, 5M linhas | 305,1 | **82,2** | 297,9 |
| CTE + filtro, 20M linhas | 78,3 | **42,0** | 128,4 |
| agregação, 50M linhas | 116,2 | **80,6** | 135,3 |

### Consultas em arquivos Parquet (5M linhas, Snappy) e pico de memória

Arquivos Parquet pré-gerados em disco (4 arquivos `fact` de 1,25M linhas + `dim` de 100k linhas), com o mesmo limite de 4 núcleos e 3 GB de memória:

| Cenário | Spark 4.3.0 | spark-rust | DuckDB 2.0.1 |
|---|---:|---:|---:|
| Parquet filtro + `GROUP BY` 1.000 chaves, 5M linhas | 244,3 ms | **37,5 ms** | 40,1 ms |
| Parquet join 5M × 100k + agregação | 293,5 ms | **49,4 ms** | 68,7 ms |
| Parquet ordenação 5M, `LIMIT 10` | 238,0 ms | **11,8 ms** | 35,8 ms |
| escrita Parquet 5M linhas (Snappy) | 584,1 ms | **117,8 ms** | 324,6 ms |
| Pico de memória RSS (`VmHWM`, suíte completa) | 2.400,1 MB | **266,9 MB** | 500,0 MB |

Como ler:

- O spark-rust (`--release` com Thin LTO, commit `f69ccb3`) foi o mais rápido em **14 de 14 consultas** frente tanto ao Apache Spark 4.3.0 (**1,44×** até **20,17×** em Top-N sobre Parquet e **15,59×** em join 5M × 1,7M) quanto ao DuckDB 2.0.1 (**10 de 10** em `range()` e **4 de 4** em Parquet — **1,07×** a **4,05×**, incluindo escrita Parquet 5M Snappy em **117,8 ms**, **2,76× mais rápido** que o DuckDB 2.0.1), consumindo **9,0× menos RAM** que o Spark (`267 MB` vs. `2.400 MB`) e **1,9× menos** que o DuckDB 2.0.1 (`500 MB`).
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
Na sonda ampla `p127` contra o Apache Spark 4.3.0 (20 collations × 42 palavras + 14 expressões: `UNICODE`, `UNICODE_CI`, `UNICODE_AI`, `UNICODE_CI_AI`, `UTF8_LCASE`, `de`, `de_CI`, `sv`, `sv_CI_AI`, `tr`, `tr_CI`, `es`, `da`, `fr_CI`, `en_US`, `sr_Cyrl`, `zh`, `ja_CI`, `lt`, `is`), **todas as 20 ordenações e todas as 14 expressões** (`ﬁ = fi`, `ß != ss` em `de_CI`, `tr_CI`, `contains`, `replace`, `startswith`, `instr`, `en_USA`, erro de `locate`) coincidem 100% com o Spark 4.3.0; a única diferença de contagem (`count(distinct)` em `UNICODE_AI`: `28` no Spark vs `27` no ICU4X) decorre de uma inconsistência interna do próprio ICU4J (`getCollationKey("ss") == getCollationKey("ß") == [79, 79, 1, 0]`, mas `compare("ss", "ß") == -1`). Como o Spark usa ICU4J e o projeto usa ICU4X, diferenças pontuais de tabela entre versões ICU podem existir fora da matriz auditada.

## Diferenças conhecidas

- **Spark Connect 4.3.0** cobre planos ZSTD, execuções reanexáveis, análise de schema e arquivos, catálogo, Python Data Source API e os nove subcomandos de Pipelines. `sameSemantics` passou 5/5 na matriz Spark 4.3.0 e canonicaliza inclusive `Drop`/`WithColumnsRenamed`/`Repartition`/`Sample` com fallback para o plano lógico normalizado do DataFusion; `semanticHash` gera um valor estável entre processos para planos determinísticos usando SHA-256 (o inteiro exato do `hashCode` interno do Catalyst não é contrato público). `ExecuteExternalCommand` usa o [plugin JVM](jvm-legado.md).
- **Failover de escrita** usa o protocolo em duas fases com fencing e heartbeat de lease do `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`): lock exclusivo com lease e geração (`O_CREAT|O_EXCL` em disco local, `PutMode::Create` em object store), heartbeat automático mantido ativo durante toda a geração de staging, backup, promoção e commit (`promote_and_commit_with_heartbeat`), promoção não-destrutiva (`hard_link`/`create_new` local e `rename_relative_if_not_exists` com fallback `If-None-Match: *` em S3/MinIO) com verificação de identidade do objeto (`dev`/`ino`/`len`/`ctime`/`mtime`/hash local e `e_tag`/`version`/`size`/`last_modified_ms` remoto) na limpeza de tentativas vencidas, recuperação idempotente de `_SUCCESS` a partir de `success_files` em `<commit_id>.json`, e `SaveMode::Overwrite` reversível com backup + restauração automática tanto no ledger quanto em object storage sem ledger (`object_store_swap_overwrite`); no disco local sem ledger, `swap_local_overwrite_dir` faz rollback em falha do segundo `rename`, mas sob `unsafe_code = "forbid"` a troca POSIX usa dois `rename`s — para atomicidade tolerante a queda no meio do swap, use `commitId` (validado em **15/15** `write_commit_ledger_tests`, `write_overwrite_safety_tests` no Connect e MinIO `s3://` real).
- **Python em cluster**: `RelType::MapPartitions` (`mapInPandas`/`mapInArrow`) é traduzido diretamente para `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` → `PythonMapPartitionsExec` no plano DataFusion/Ballista, com `LogicalNodeCodec`, `PhysicalNodeCodec` (HMAC-SHA256) e `PartitionSlicer` (preservando `SPARK_RUST_PARTITION_ID` global entre workers) registrados em `connect`, `master` e `worker`, além de codecs lógicos para `SortWithinPartitions`, `KeptSort`, `SparkLocalScan` e `MemTable` multi-partição. Validado em cluster multi-host Docker (4 containers independentes em rede isolada: `sr-master`, `sr-worker-1`, `sr-worker-2`, `sr-connect`), executando `mapInPandas` nos dois workers (`pids=0..7`), `cartesian` com acumuladores exatos e `docker kill -s SIGKILL sr-worker-2` no meio da execução com reescalonamento automático e resultado idêntico (`40/40` linhas, acumuladores `210/210`), e revalidado no commit `ef39a50` com os novos planos pós-`a865a10` (`p01` Parquet filtro + `GROUP BY`, `GROUP BY` 40k chaves, escrita Parquet Snappy, `cartesian` e `saveAsTextFile`).
- **MLlib** processa partições em streaming paralelo para `LinearRegression` (incluindo `weightCol`, conferido até `3,91e-14` contra o Spark 4.3.0 nas 8 combinações de `fitIntercept`/`standardization`/`regParam`), `KMeans` e `NaiveBayes`. A persistência Parquet bidirecional Spark 4.3.0 ↔ `spark-rust` foi validada ao vivo em **13/13 modelos** (`LinearRegression`, `LogisticRegression`, `LinearSVC`, `KMeans`, `NaiveBayes`, `StandardScaler`, `MaxAbsScaler`, `MinMaxScaler`, `PCA`, `StringIndexer`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GeneralizedLinearRegression`).
- **GraphX** tem runtime distribuído BSP/Pregel sobre TCP com suporte a endereços multi-host (`TcpBspCluster::bind_hosts`), timeouts de `accept`/leitura para detecção de queda de peer, placement round-robin a partir de workers do scheduler (`TcpBspCluster::from_scheduler_workers` / `plan_cluster_placement`) e recuperação tolerante a falhas via checkpoints de superstep (`distributed_pregel_fault_tolerant`, **5/5** testes unitários + validação multi-host em **3 containers Docker independentes** com queda de worker no superstep 2, rollback de checkpoint e convergência exata de `12/12` vértices).
- **SQL e formatos**: o fallback de `LATERAL` usa `SPARK_RUST_LATERAL_MAX_BINDINGS` (padrão 10.000) como limite de cache em memória (com evicção na saturação, sem erro acima de 10 mil valores externos distintos; validado ao vivo com 15 valores distintos e `MAX_BINDINGS=3`). `to_avro` sem schema coincide byte a byte com o Spark 4.3.0 inclusive em literais (6/6), e leitura/escrita Avro particionada em MinIO S3 real com `avroSchemaUrl` HTTPS foi validada ao vivo contra o Spark 4.3.0. O writer Parquet paralelo usa `tokio::task::JoinSet` com cancelamento (`abort_all`) e espera das partições irmãs antes de propagar erro (`5/5` `spark_parquet_write`). Permanece a diferença de `COUNT(DISTINCT)` em `UNICODE_AI` (`28` vs. `27`) causada pela inconsistência interna do ICU4J descrita acima.
- **RDD**: no adaptador Python (`python/spark_rust_rdd.py`), `cartesian` executa de forma distribuída em chunks limitados (sem `.collect()` no driver, sem fallback `crossJoin`), com spill automático para disco via `SpooledTemporaryFile` em partições grandes/desbalanceadas (`SPARK_RUST_CARTESIAN_SPILL_BYTES`, padrão `4 MiB`) e cache único de descoberta de partições desconhecidas liberado explicitamente em `unpersist()` e via `weakref.finalize`, preservando `P_l * P_r` partições, reavaliação por elemento/partição e atalho para esquerda vazia; `saveAsTextFile` usa `write_text_rdd_with_options` em streaming por partição tanto em disco local quanto em object storage remoto (`RemoteTextPartUploader` com `put_multipart` em chunks de 5 MiB para `uncompressed`/`gzip`/`bzip2`/`zstd` e rollback completo de todas as partes já gravadas em qualquer erro tardio), preservando exatamente 1 arquivo `part-00000..part-(N-1)` por partição (incluindo partições vazias, `emptyRDD` e `NativeSession::read_batches` preservando partições explícitas sob volume), verificando existência prévia sem disparar acumuladores e suportando todos os 7 codecs (`uncompressed`, `gzip`, `bzip2`, `deflate`, `snappy`, `lz4`, `zstd`) — validado nos testes versionados `test_spark_rust_rdd_cartesian_accumulators.py`, `test_spark_rust_rdd_save_text_accumulators.py`, `test_spark_rust_rdd_lineage.py`, spill forçado de `cartesian`, ações repetidas + `unpersist()`, e **MinIO `s3://` real** (erro tardio com zero sobras e multipart > 5 MiB plain/gzip). No `engine-rdd`, `PySparkHashProfile::configured()` permite selecionar o perfil CPython globalmente via `SPARK_RUST_PYSPARK_HASH_PROFILE=auto|siphash13|siphash24` (mantendo `SipHash24` como padrão para retrocompatibilidade com fixtures Python 3.10), além de `PySparkAutoPartitioner`.
- **Regressão consolidada no commit `f69ccb3`**: **624/624** testes Rust (`--workspace --lib` + `-p engine-rdd --tests`, 84 suítes, incluindo **15/15** `write_commit_ledger_tests` e testes de overwrite local/S3 no Connect) + integração ao vivo em **MinIO `s3://` real**, testes Python RDD versionados, spill forçado de `cartesian` (`4 KiB`), cluster Ballista (`master` + 2 `worker`s + `connect`) e baterias diferenciais ao vivo contra Apache Spark 4.3.0 — 100% verdes.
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
