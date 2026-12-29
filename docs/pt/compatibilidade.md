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
| agregação, 10M linhas | 161,6 | **25,6** | 32,5 |
| `GROUP BY` 1.000 chaves, 10M linhas | 240,3 | **41,6** | 119,7 |
| `GROUP BY` 1M chaves, 10M linhas | 1.208,7 | **235,3** | 587,4 |
| join 5M × 1,7M | 964,2 | **85,6** | 242,6 |
| `count(DISTINCT)`, 10M linhas | 246,0 | **67,4** | 233,8 |
| ordenação 10M, `LIMIT 5` | 322,2 | **36,5** | 120,7 |
| janela `row_number()`, 2M linhas | 287,0 | **145,4** | 176,3 |
| `concat` + `LIKE` em strings, 5M linhas | 332,6 | **82,3** | 306,8 |
| CTE + filtro, 20M linhas | 83,5 | **42,4** | 129,2 |
| agregação, 50M linhas | 135,8 | **79,1** | 144,6 |

### Consultas em arquivos Parquet (5M linhas, Snappy) e pico de memória

Arquivos Parquet pré-gerados em disco (4 arquivos `fact` de 1,25M linhas + `dim` de 100k linhas), com o mesmo limite de 4 núcleos e 3 GB de memória:

| Cenário | Spark 4.3.0 | spark-rust | DuckDB 2.0.1 |
|---|---:|---:|---:|
| Parquet filtro + `GROUP BY` 1.000 chaves, 5M linhas | 237,5 ms | **35,3 ms** | 38,3 ms |
| Parquet join 5M × 100k + agregação | 282,1 ms | **48,2 ms** | 66,0 ms |
| Parquet ordenação 5M, `LIMIT 10` | 243,8 ms | **11,6 ms** | 33,3 ms |
| escrita Parquet 5M linhas (Snappy) | 617,6 ms | **113,7 ms** | 345,8 ms |
| Pico de memória RSS (`VmHWM`, suíte completa) | 2.413,2 MB | **262,7 MB** | 689,0 MB |

Como ler:

- O spark-rust (`--release` com Thin LTO, commit `ef39a50`) foi o mais rápido em **14 de 14 consultas** frente tanto ao Apache Spark 4.3.0 (**1,72×** até **21,02×** em Top-N sobre Parquet e **11,27×** em join 5M × 1,7M) quanto ao DuckDB 2.0.1 (**10 de 10** em `range()` e **4 de 4** em Parquet — **1,08×** a **3,73×**, incluindo escrita Parquet 5M Snappy em **113,7 ms**, **3,04× mais rápido** que o DuckDB 2.0.1), consumindo **9,2× menos RAM** que o Spark (`263 MB` vs. `2.413 MB`) e **2,6× menos** que o DuckDB 2.0.1 (`689 MB`).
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
- **Failover de escrita** usa o protocolo em duas fases com fencing e heartbeat de lease do `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`): lock exclusivo com lease e geração (`O_CREAT|O_EXCL` em disco local, `PutMode::Create` em object store), heartbeat automático em produção (`start_lease_heartbeat` renovando a cada `lease_ttl_ms / 3` via `PutMode::Update` / verificação de inode), promoção não-destrutiva (`hard_link`/`create_new` local e `rename_relative_if_not_exists` em object store) com dupla verificação pré e pós-I/O por arquivo, publicação de `_SUCCESS` somente após a criação exclusiva de `<commit_id>.json` e `SaveMode::Overwrite` via staging + troca atômica para preservar dados antigos sob falha (validado em **10/10** `write_commit_ledger_tests` + `write_overwrite_safety_tests` no Connect).
- **Python em cluster**: `RelType::MapPartitions` (`mapInPandas`/`mapInArrow`) é traduzido diretamente para `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` → `PythonMapPartitionsExec` no plano DataFusion/Ballista, com `LogicalNodeCodec`, `PhysicalNodeCodec` (HMAC-SHA256) e `PartitionSlicer` (preservando `SPARK_RUST_PARTITION_ID` global entre workers) registrados em `connect`, `master` e `worker`, além de codecs lógicos para `SortWithinPartitions`, `KeptSort`, `SparkLocalScan` e `MemTable` multi-partição. Validado em cluster multi-host Docker (4 containers independentes em rede isolada: `sr-master`, `sr-worker-1`, `sr-worker-2`, `sr-connect`), executando `mapInPandas` nos dois workers (`pids=0..7`), `cartesian` com acumuladores exatos e `docker kill -s SIGKILL sr-worker-2` no meio da execução com reescalonamento automático e resultado idêntico (`40/40` linhas, acumuladores `210/210`), e revalidado no commit `ef39a50` com os novos planos pós-`a865a10` (`p01` Parquet filtro + `GROUP BY`, `GROUP BY` 40k chaves, escrita Parquet Snappy, `cartesian` e `saveAsTextFile`).
- **MLlib** processa partições em streaming paralelo para `LinearRegression` (incluindo `weightCol`, conferido até `3,91e-14` contra o Spark 4.3.0 nas 8 combinações de `fitIntercept`/`standardization`/`regParam`), `KMeans` e `NaiveBayes`. A persistência Parquet bidirecional Spark 4.3.0 ↔ `spark-rust` foi validada ao vivo em **13/13 modelos** (`LinearRegression`, `LogisticRegression`, `LinearSVC`, `KMeans`, `NaiveBayes`, `StandardScaler`, `MaxAbsScaler`, `MinMaxScaler`, `PCA`, `StringIndexer`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GeneralizedLinearRegression`).
- **GraphX** tem runtime distribuído BSP/Pregel sobre TCP com suporte a endereços multi-host (`TcpBspCluster::bind_hosts`), timeouts de `accept`/leitura para detecção de queda de peer, placement round-robin a partir de workers do scheduler (`TcpBspCluster::from_scheduler_workers` / `plan_cluster_placement`) e recuperação tolerante a falhas via checkpoints de superstep (`distributed_pregel_fault_tolerant`, **5/5** testes unitários + validação multi-host em **3 containers Docker independentes** com queda de worker no superstep 2, rollback de checkpoint e convergência exata de `12/12` vértices).
- **SQL e formatos**: o fallback de `LATERAL` usa `SPARK_RUST_LATERAL_MAX_BINDINGS` (padrão 10.000) como limite de cache em memória (com evicção na saturação, sem erro acima de 10 mil valores externos distintos; validado ao vivo com 15 valores distintos e `MAX_BINDINGS=3`). `to_avro` sem schema coincide byte a byte com o Spark 4.3.0 inclusive em literais (6/6), e leitura/escrita Avro particionada em MinIO S3 real com `avroSchemaUrl` HTTPS foi validada ao vivo contra o Spark 4.3.0. O writer Parquet paralelo usa `tokio::task::JoinSet` com cancelamento (`abort_all`) e espera das partições irmãs antes de propagar erro (`5/5` `spark_parquet_write`). Permanece a diferença de `COUNT(DISTINCT)` em `UNICODE_AI` (`28` vs. `27`) causada pela inconsistência interna do ICU4J descrita acima.
- **RDD**: no adaptador Python (`python/spark_rust_rdd.py`), `cartesian` executa de forma distribuída em chunks limitados (sem `.collect()` no driver, sem fallback `crossJoin` e com cache único na descoberta de partições desconhecidas para evitar reavaliação dupla de callbacks), preservando `P_l * P_r` partições, reavaliação por elemento/partição e atalho para esquerda vazia; `saveAsTextFile` usa `write_text_rdd_with_options` em streaming por partição para staging (sem reter batches/payloads em RAM) preservando exatamente 1 arquivo `part-00000..part-(N-1)` por partição (incluindo partições vazias, `emptyRDD` e `NativeSession::read_batches` preservando partições explícitas sob volume), verificando existência prévia sem disparar acumuladores e suportando disco local, URIs remotas (`s3://`, `gs://`, `abfss://`, `oci://`) e todos os 7 codecs (`uncompressed`, `gzip`, `bzip2`, `deflate`, `snappy`, `lz4`, `zstd`) — validado nos testes versionados `test_spark_rust_rdd_cartesian_accumulators.py` (expectativas idênticas ao Spark clássico), `test_spark_rust_rdd_save_text_accumulators.py` (contagem exata de `part-*` também no nativo), `test_spark_rust_rdd_lineage.py`, 50k linhas plain/gzip + limpeza em falha e MinIO `s3://` real. No `engine-rdd`, `PySparkHashProfile::configured()` permite selecionar o perfil CPython globalmente via `SPARK_RUST_PYSPARK_HASH_PROFILE=auto|siphash13|siphash24` (mantendo `SipHash24` como padrão para retrocompatibilidade com fixtures Python 3.10), além de `PySparkAutoPartitioner`.
- **Regressão consolidada no commit `ef39a50`**: **584/584** testes Rust compilados no commit atual (**372/372** `--workspace --lib`: `engine-core` 0/0, `engine-spi` 0/0, `engine-graph` 5/5, `engine-ml` 16/16, `engine-rdd` 32/32, `engine-cluster` 4/4, `engine-platform` 11/11, `engine-sql` 173/173, `engine-connect` 131/131 + **212/212** `engine-rdd --tests` em 73 suítes) + integração local e cluster Ballista (`master` + 2 `worker`s + `connect`) com todos os planos pós-`a865a10`, testes Python RDD versionados atualizados, volume 50k, falha/cancelamento e alta cardinalidade (50k/100k chaves) + baterias diferenciais ao vivo contra Apache Spark 4.3.0 — 100% verdes.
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
