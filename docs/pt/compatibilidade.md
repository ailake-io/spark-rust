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
| agregação, 10M linhas | 182,9 | **24,9** | 31,7 |
| `GROUP BY` 1.000 chaves, 10M linhas | 267,3 | **44,1** | 116,0 |
| `GROUP BY` 1M chaves, 10M linhas | 1.306,5 | **202,7** | 559,3 |
| join 5M × 1,7M | 959,0 | **65,3** | 218,2 |
| `count(DISTINCT)`, 10M linhas | 250,2 | **64,0** | 212,7 |
| ordenação 10M, `LIMIT 5` | 253,1 | **33,4** | 118,0 |
| janela `row_number()`, 2M linhas | 276,9 | **143,3** | 166,7 |
| `concat` + `LIKE` em strings, 5M linhas | 280,5 | **79,7** | 285,5 |
| CTE + filtro, 20M linhas | 71,1 | **42,6** | 125,6 |
| agregação, 50M linhas | 129,0 | **80,2** | 132,4 |

### Consultas em arquivos Parquet (5M linhas, Snappy) e pico de memória

Arquivos Parquet pré-gerados em disco (4 arquivos `fact` de 1,25M linhas + `dim` de 100k linhas), com o mesmo limite de 4 núcleos e 3 GB de memória:

| Cenário | Spark 4.3.0 | spark-rust | DuckDB 2.0.1 |
|---|---:|---:|---:|
| Parquet filtro + `GROUP BY` 1.000 chaves, 5M linhas | 212,8 ms | 36,0 ms | **35,5 ms** |
| Parquet join 5M × 100k + agregação | 254,3 ms | **46,2 ms** | 59,8 ms |
| Parquet ordenação 5M, `LIMIT 10` | 224,4 ms | **11,6 ms** | 30,8 ms |
| escrita Parquet 5M linhas (Snappy) | 517,3 ms | **113,2 ms** | 324,9 ms |
| Pico de memória RSS (`VmHWM`, suíte completa) | 2.504,6 MB | **262,3 MB** | 488,2 MB |

Como ler:

- O spark-rust (`--release` com Thin LTO, commit `a865a10`) foi o mais rápido em **13 das 14 consultas** (**10 de 10** em `range()` e **3 de 4** em Parquet, incluindo escrita Parquet 5M Snappy em **113,2 ms** — **2,87× mais rápido** que o DuckDB 2.0.1 com paralelismo por partição e cálculo de `.crc` em streaming) frente ao DuckDB 2.0.1 e superou o Apache Spark 4.3.0 em **14 de 14** (de **1,61×** até **19,36×** em Top-N sobre Parquet e **14,69×** em join 5M × 1,7M), consumindo **9,5× menos RAM** que o Spark (`262 MB` vs. `2.505 MB`) e **1,9× menos** que o DuckDB 2.0.1 (`488 MB`).
- A única consulta em que o DuckDB 2.0.1 ficou à frente foi Parquet filtro + `GROUP BY` 1.000 chaves por **0,5 ms** (`35,5 ms` vs. `36,0 ms`, `0,99×`), onde o spark-rust executa no servidor em ~30,3 ms e carrega ~5,7 ms da ida e volta completa do Spark Connect gRPC+Arrow.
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
- **Failover de escrita** usa o protocolo em duas fases com fencing de lease do `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`): lock exclusivo com lease e geração (`O_CREAT|O_EXCL` em disco local, `PutMode::Create` em object store), renovação condicional de lease (`renew_lease` com `PutMode::Update` / verificação de inode), revalidação ativa do lease antes de `.pending.json`, antes de cada arquivo promovido e criação exclusiva de `<commit_id>.json`, barrando escritores zumbis cujo lease expirou e limpando arquivos órfãos após queda (validado em **7/7** `write_commit_ledger_tests`, incluindo fencing de escritor lento com nova tentativa em curso e já concluída em disco local e S3 `InMemory`).
- **Python em cluster**: `RelType::MapPartitions` (`mapInPandas`/`mapInArrow`) é traduzido diretamente para `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` → `PythonMapPartitionsExec` no plano DataFusion/Ballista, com `LogicalNodeCodec`, `PhysicalNodeCodec` (HMAC-SHA256) e `PartitionSlicer` (preservando `SPARK_RUST_PARTITION_ID` global entre workers) registrados em `connect`, `master` e `worker`, além de codecs lógicos para `SortWithinPartitions`, `KeptSort`, `SparkLocalScan` e `MemTable` multi-partição. Validado em cluster multi-host Docker (4 containers independentes em rede isolada: `sr-master`, `sr-worker-1`, `sr-worker-2`, `sr-connect`), executando `mapInPandas` nos dois workers (`pids=0..7`), `cartesian` com acumuladores exatos e `docker kill -s SIGKILL sr-worker-2` no meio da execução com reescalonamento automático e resultado idêntico (`40/40` linhas, acumuladores `210/210`).
- **MLlib** processa partições em streaming paralelo para `LinearRegression` (incluindo `weightCol`, conferido até `3,91e-14` contra o Spark 4.3.0 nas 8 combinações de `fitIntercept`/`standardization`/`regParam`), `KMeans` e `NaiveBayes`. A persistência Parquet bidirecional Spark 4.3.0 ↔ `spark-rust` foi validada ao vivo em **13/13 modelos** (`LinearRegression`, `LogisticRegression`, `LinearSVC`, `KMeans`, `NaiveBayes`, `StandardScaler`, `MaxAbsScaler`, `MinMaxScaler`, `PCA`, `StringIndexer`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GeneralizedLinearRegression`).
- **GraphX** tem runtime distribuído BSP/Pregel sobre TCP com suporte a endereços multi-host (`TcpBspCluster::bind_hosts`), timeouts de `accept`/leitura para detecção de queda de peer, placement round-robin a partir de workers do scheduler (`TcpBspCluster::from_scheduler_workers` / `plan_cluster_placement`) e recuperação tolerante a falhas via checkpoints de superstep (`distributed_pregel_fault_tolerant`, **5/5** testes unitários + validação multi-host em **3 containers Docker independentes** com queda de worker no superstep 2, rollback de checkpoint e convergência exata de `12/12` vértices).
- **SQL e formatos**: o fallback de `LATERAL` usa `SPARK_RUST_LATERAL_MAX_BINDINGS` (padrão 10.000) como limite de cache em memória (com evicção na saturação, sem erro acima de 10 mil valores externos distintos; validado ao vivo com 15 valores distintos e `MAX_BINDINGS=3`). `to_avro` sem schema coincide byte a byte com o Spark 4.3.0 inclusive em literais (6/6), e leitura/escrita Avro particionada em MinIO S3 real com `avroSchemaUrl` HTTPS foi validada ao vivo contra o Spark 4.3.0. Permanece a diferença de `COUNT(DISTINCT)` em `UNICODE_AI` (`28` vs. `27`) causada pela inconsistência interna do ICU4J descrita acima.
- **RDD**: no adaptador Python (`python/spark_rust_rdd.py`), `cartesian` executa de forma distribuída (sem `.collect()` no driver e sem fallback `crossJoin`), preservando `P_l * P_r` partições, reavaliação por elemento/partição e atalho para esquerda vazia tanto com contagens conhecidas quanto desconhecidas; `saveAsTextFile` usa `write_text_rdd_with_options` preservando exatamente 1 arquivo `part-00000..part-(N-1)` por partição (incluindo partições vazias e `emptyRDD`), verificando existência prévia sem disparar acumuladores e suportando disco local, URIs remotas (`s3://`, `gs://`, `abfss://`, `oci://`) e todos os 7 codecs (`uncompressed`, `gzip`, `bzip2`, `deflate`, `snappy`, `lz4`, `zstd`) — validado ao vivo em disco local e MinIO `s3://` real + `test_spark_rust_rdd_lineage.py`. No `engine-rdd`, `PySparkHashProfile::configured()` permite selecionar o perfil CPython globalmente via `SPARK_RUST_PYSPARK_HASH_PROFILE=auto|siphash13|siphash24` (mantendo `SipHash24` como padrão para retrocompatibilidade com fixtures Python 3.10), além de `PySparkAutoPartitioner`.
- **Regressão consolidada no commit `ff94e30`**: **373/373** testes unitários e de compatibilidade do workspace (`engine-core` 0/0, `engine-graph` 5/5, `engine-ml` 16/16, `engine-rdd` 43/43, `engine-cluster` 4/4, `engine-platform` 11/11, `engine-sql` 164/164, `engine-connect` 130/130) + baterias diferenciais ao vivo contra o Apache Spark 4.3.0 (MLlib 13/13 + `weightCol` 8/8, `to_avro` 6/6, `LATERAL`, `semanticHash`, `p127`, Avro 8/8, MinIO S3/HTTPS, RDD local/MinIO e multi-host Docker GraphX/Ballista com `SIGKILL`) passaram 100%.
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
