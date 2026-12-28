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
| agregação, 10M linhas | 216,2 | 49,2 | **39,1** |
| `GROUP BY` 1.000 chaves, 10M linhas | 483,9 | **60,8** | 146,9 |
| `GROUP BY` 1M chaves, 10M linhas | 1.576,0 | **441,3** | 845,2 |
| join 5M × 1,7M | 1.241,8 | **109,1** | 296,6 |
| `count(DISTINCT)`, 10M linhas | 400,6 | **130,2** | 351,0 |
| ordenação 10M, `LIMIT 5` | 365,8 | **53,2** | 148,7 |
| janela `row_number()`, 2M linhas | 355,5 | **228,4** | 249,4 |
| `concat` + `LIKE` em strings, 5M linhas | 354,8 | **107,2** | 362,8 |
| CTE + filtro, 20M linhas | 113,9 | **69,9** | 160,5 |
| agregação, 50M linhas | 157,5 | **138,5** | 164,0 |

### Consultas em arquivos Parquet (5M linhas, Snappy) e pico de memória

Arquivos Parquet pré-gerados em disco (4 arquivos `fact` de 1,25M linhas + `dim` de 100k linhas), com o mesmo limite de 4 núcleos e 3 GB de memória:

| Cenário | Spark 4.3.0 | spark-rust | DuckDB 2.0.1 |
|---|---:|---:|---:|
| Parquet filtro + `GROUP BY` 1.000 chaves, 5M linhas | 332,4 ms | 77,3 ms | **54,4 ms** |
| Parquet join 5M × 100k + agregação | 385,0 ms | **73,7 ms** | 117,6 ms |
| Parquet ordenação 5M, `LIMIT 10` | 357,7 ms | **16,5 ms** | 52,7 ms |
| escrita Parquet 5M linhas (Snappy) | 660,8 ms | **584,7 ms** | 723,0 ms |
| Pico de memória RSS (`VmHWM`, suíte completa) | 2.607,7 MB | **270,1 MB** | 590,3 MB |

Como ler:

- O spark-rust foi o mais rápido em **12 das 14 consultas** (**9 de 10** em `range()` e **3 de 4** em Parquet) frente ao DuckDB 2.0.1 (contra o DuckDB 1.5.3 venceu 13 de 14) e superou o Apache Spark 4.3.0 em **14 de 14** (de **1,13×** até **21,7×** em Top-N sobre Parquet e **11,4×** em join 5M × 1,7M), consumindo **9,7× menos RAM** que o Spark (`270 MB` vs. `2.608 MB`) e **2,2× menos** que o DuckDB 2.0.1 (`590 MB`).
- O DuckDB 2.0.1 venceu em agregação pura de 10M linhas sobre `range()` (39,1 ms vs. 49,2 ms) e em Parquet filtro + `GROUP BY` 1.000 chaves (54,4 ms vs. 77,3 ms, sendo que o spark-rust inclui a ida e volta do Spark Connect).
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

- **Spark Connect 4.3.0** cobre planos ZSTD, execuções reanexáveis, análise de schema e arquivos, catálogo, Python Data Source API e os nove subcomandos de Pipelines. `sameSemantics` passou 5/5 na matriz Spark 4.3.0 e canonicaliza inclusive `Drop`/`WithColumnsRenamed`/`Repartition`/`Sample` com fallback para o plano lógico normalizado do DataFusion; `semanticHash` usa SHA-256 determinístico entre processos consistente com `sameSemantics` (o inteiro exato do `hashCode` interno do Catalyst não é contrato público). `ExecuteExternalCommand` usa o [plugin JVM](jvm-legado.md).
- **Failover de escrita** usa o protocolo em duas fases do `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`): lock exclusivo com lease (`O_CREAT|O_EXCL` em disco local, `PutMode::Create` em object store) serializando tentativas concorrentes, manifesto `.pending.json` gravado antes da promoção dos arquivos em staging e limpeza automática de arquivos órfãos caso haja queda entre publicação e gravação de `<commit_id>.json` (validado em testes de crash-window, concorrência 4× e `s3://`).
- **Python em cluster**: `RelType::MapPartitions` (`mapInPandas`/`mapInArrow`) é traduzido diretamente para `PythonMapPartitionsNode` → `PythonMapPartitionsPlanner` → `PythonMapPartitionsExec` no plano DataFusion/Ballista, com `LogicalNodeCodec` e `PhysicalNodeCodec` autenticados por HMAC-SHA256 registrados em `connect`, `master` e `worker` (validado em 5/5 testes unitários e `test_spark_rust_rdd_lineage.py`).
- **MLlib** processa partições em streaming paralelo para `LinearRegression` (incluindo `weightCol`, conferido até `3,91e-14` contra o Spark 4.3.0 nas 8 combinações de `fitIntercept`/`standardization`/`regParam`), `KMeans` e `NaiveBayes`. A persistência Parquet bidirecional Spark 4.3.0 ↔ `spark-rust` foi validada ao vivo em **13/13 modelos** (`LinearRegression`, `LogisticRegression`, `LinearSVC`, `KMeans`, `NaiveBayes`, `StandardScaler`, `MaxAbsScaler`, `MinMaxScaler`, `PCA`, `StringIndexer`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GeneralizedLinearRegression`).
- **GraphX** tem runtime distribuído BSP/Pregel sobre TCP com suporte a endereços multi-host (`TcpBspCluster::bind_hosts`), placement round-robin a partir de workers do scheduler (`TcpBspCluster::from_scheduler_workers` / `plan_cluster_placement`) e recuperação tolerante a falhas via checkpoints de superstep (`distributed_pregel_fault_tolerant`, 5/5 testes incluindo injeção de queda de worker no meio de um superstep).
- **SQL e formatos**: o fallback de `LATERAL` usa `SPARK_RUST_LATERAL_MAX_BINDINGS` (padrão 10.000) como limite de cache em memória (com evicção na saturação, sem erro acima de 10 mil valores externos distintos; validado ao vivo com 15 valores distintos e `MAX_BINDINGS=3`). `to_avro` sem schema coincide byte a byte com o Spark 4.3.0 inclusive em literais (6/6), e leitura/escrita Avro particionada em MinIO S3 real com `avroSchemaUrl` HTTPS foi validada ao vivo contra o Spark 4.3.0. Permanece a diferença de `COUNT(DISTINCT)` em `UNICODE_AI` (`28` vs. `27`) causada pela inconsistência interna do ICU4J descrita acima.
- **RDD**: no adaptador Python (`python/spark_rust_rdd.py`), `cartesian` preserva `P_l * P_r` partições, reavaliação por elemento/partição e não avalia o lado direito quando a partição esquerda está vazia; `saveAsTextFile` preserva exatamente 1 arquivo por partição (incluindo partições vazias), suporta `compressionCodecClass` (`GzipCodec`, `BZip2Codec`, `DeflateCodec`, etc.) e verifica existência prévia sem disparar acumuladores. No `engine-rdd`, `PySparkHashProfile::configured()` permite selecionar o perfil CPython globalmente via `SPARK_RUST_PYSPARK_HASH_PROFILE=auto|siphash13|siphash24` (mantendo `SipHash24` como padrão para retrocompatibilidade com fixtures Python 3.10), além de `PySparkAutoPartitioner`.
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
