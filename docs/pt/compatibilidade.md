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
`spark.sql.shuffle.partitions=4`; DuckDB 1.5.3 com `threads=4` e
`memory_limit=3GB`; spark-rust em build release no modo local (4 partições,
seguindo o limite de CPU), consultado pelo PySpark via Spark Connect. Cada
valor é a mediana de 5 execuções após um aquecimento; os resultados foram
idênticos nos três.

### Consultas sobre `range()`

| Consulta | Spark 4.3.0 (ms) | spark-rust (ms) | DuckDB 1.5.3 (ms) |
|---|---:|---:|---:|
| agregação, 10M linhas | 222,2 | **35,5** | 72,5 |
| `GROUP BY` 1.000 chaves, 10M linhas | 267,4 | **52,4** | 248,0 |
| `GROUP BY` 1M chaves, 10M linhas | 1.646,0 | **355,3** | 1.049,1 |
| join 5M × 1,7M | 1.204,9 | **85,9** | 251,8 |
| `count(DISTINCT)`, 10M linhas | 404,7 | **98,4** | 327,5 |
| ordenação 10M, `LIMIT 5` | 363,8 | **49,2** | 231,6 |
| janela `row_number()`, 2M linhas | 434,4 | **219,2** | 227,1 |
| `concat` + `LIKE` em strings, 5M linhas | 365,8 | **100,3** | 362,7 |
| CTE + filtro, 20M linhas | 93,3 | **67,9** | 311,4 |
| agregação, 50M linhas | 159,3 | **129,3** | 246,5 |

### Consultas em arquivos Parquet (5M linhas, Snappy) e pico de memória

Arquivos Parquet pré-gerados em disco (4 arquivos `fact` de 1,25M linhas + `dim` de 100k linhas), com o mesmo limite de 4 núcleos e 3 GB de memória:

| Cenário | Spark 4.3.0 | spark-rust | DuckDB 1.5.3 |
|---|---:|---:|---:|
| Parquet filtro + `GROUP BY` 1.000 chaves, 5M linhas | 323,8 ms | 61,2 ms | **54,3 ms** |
| Parquet join 5M × 100k + agregação | 374,6 ms | **62,4 ms** | 114,8 ms |
| Parquet ordenação 5M, `LIMIT 10` | 330,8 ms | **14,2 ms** | 53,1 ms |
| escrita Parquet 5M linhas (Snappy) | 765,6 ms | **474,1 ms** | 706,3 ms |
| Pico de memória RSS (`VmHWM`, suíte completa) | 2.490,0 MB | **282,0 MB** | 797,6 MB |

Como ler:

- O spark-rust foi o mais rápido em **13 das 14 consultas** (**10 de 10** em `range()` e **3 de 4** em Parquet) e superou o Apache Spark 4.3.0 em **14 de 14** (de **1,2×** até **23,3×** em Top-N sobre Parquet e **14,0×** em join 5M × 1,7M), consumindo **8,8× menos RAM** que o Spark (`282 MB` vs. `2.490 MB`) e **2,8× menos** que o DuckDB (`798 MB`).
- O DuckDB ficou 6,9 ms à frente em Parquet filtro + `GROUP BY` 1.000 chaves (54,3 ms vs. 61,2 ms, sendo que o spark-rust inclui a ida e volta do Spark Connect).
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
de mensagem não estão disponíveis. Diferenças: `to_avro` sem schema marca
como nuláveis valores montados com literais (no Spark não são), o que
acrescenta o byte do ramo `["T","null"]`; colunas nuláveis saem iguais ao
Spark, e um schema explícito dá os bytes exatos. Leitores e escritores de arquivo aceitam `avroSchema` e `avroSchemaUrl` (caminho local, `file:`, `http://` e `https://`). Todos os 6 codecs (`uncompressed`, `deflate`, `snappy`, `zstandard`, `xz`, `bzip2`), `positionalFieldMatching`, `recordName`/`recordNamespace`, `avroSchemaUrl` (`http://` e `file://`) com promoção `INT`→`BIGINT` e escrita/leitura particionada foram validados bidirecionalmente contra o Spark 4.3.0 (8/8 iguais). O Connect também aplica `avroSchemaUrl` e inferência do writer schema em arquivos Avro em object store (`s3://`) com `basePath` explícito e partição `day=2026`.
Valores Protobuf `Any` têm todos os Google Well-Known Types (`Timestamp`, `Duration`, `Any`, `Empty` e os 9 wrappers primitivos) registrados automaticamente em `Descriptors::load`, mesmo quando ausentes do descriptor set do usuário; URLs desconhecidas falham com `MALFORMED_PROTOBUF_MESSAGE`, como no Spark 4.3.0. Mensagens Protobuf recursivas falham
com `RECURSIVE_PROTOBUF_SCHEMA`, como no padrão do Spark. Arquivos de
descriptor precisam ser arquivos comuns de até 16 MiB; descriptors com
referências que não resolvem são recusados, e uma mensagem pode expandir para
no máximo 100.000 campos.

## Collations Unicode

O motor usa ICU4X para as chaves de ordenação Unicode e os tailorings de locale.
Na sonda ampla `p127` contra o Apache Spark 4.3.0 (20 collations × 42 palavras + 14 expressões: `UNICODE`, `UNICODE_CI`, `UNICODE_AI`, `UNICODE_CI_AI`, `UTF8_LCASE`, `de`, `de_CI`, `sv`, `sv_CI_AI`, `tr`, `tr_CI`, `es`, `da`, `fr_CI`, `en_US`, `sr_Cyrl`, `zh`, `ja_CI`, `lt`, `is`), **todas as 20 ordenações e todas as 14 expressões** (`ﬁ = fi`, `ß != ss` em `de_CI`, `tr_CI`, `contains`, `replace`, `startswith`, `instr`, `en_USA`, erro de `locate`) coincidem 100% com o Spark 4.3.0; a única diferença de contagem (`count(distinct)` em `UNICODE_AI`: `28` no Spark vs `27` no ICU4X) decorre de uma inconsistência interna do próprio ICU4J (`getCollationKey("ss") == getCollationKey("ß") == [79, 79, 1, 0]`, mas `compare("ss", "ß") == -1`). Como o Spark usa ICU4J e o projeto usa ICU4X, diferenças pontuais de tabela entre versões ICU podem existir fora da matriz auditada.

## Diferenças conhecidas

- **Protocolo Spark Connect 4.3.0 (100% das variantes de `CommandType` e `RelType`)**: planos comprimidos ZSTD (`ExecutePlan` e `AnalyzePlan`), execuções reanexáveis (`ReattachExecute`/`ReleaseExecute`), `sameSemantics`/`semanticHash`, `inputFiles`, `htmlString` (`_repr_html_`), `Parse` (CSV/JSON/XML sobre DataFrame), catálogo (`refreshByPath`, `createExternalTable`, `dropView`, ...), `RemoveCachedRemoteRelation`, `GetResources`, `PipelineCommand` (todos os 9 subcomandos de Spark Declarative Pipelines, incluindo SQL graph elements, AUTO CDC SCD1/SCD2, dry run e output flows), Python Data Source API (`RegisterDataSource`, `CommonInlineUserDefinedDataSource`, leitura e escrita) e `ExecuteExternalCommand` (via `ExternalCommandProvider` no [bridge JVM](jvm-legado.md) opcional).
- **Escala, MLlib, GraphX e execução distribuída**:
  - **MLlib**: paridade completa de parâmetros nos estimadores (`LinearSVC fitIntercept=false`, `KMeans cosine`, `NaiveBayes bernoulli/complement/gaussian`, `MLP gd`, `GLR binomial/probit`, `OneVsRest` genérico, `LinearRegression` com `standardization=true/false` e penalidade L2 do `WeightedLeastSquares` coincidindo até `< 1e-12` com o Spark 4.3.0), persistência Parquet bidirecional validada contra o Spark 4.3.0 ao vivo, e treinamento streaming/partição-paralelo (`LinearRegression` via TSQR, `KMeans` Lloyd em streaming e `NaiveBayes`) sem materializar `Vec<MlVector>` no driver.
  - **GraphX**: runtime distribuído BSP/Pregel (`InProcessBspTransport` e `TcpBspTransport`/`TcpBspCluster` sobre sockets TCP reais) com combiners no emissor e sincronização de réplicas de vértices.
  - **Workers Python distribuídos e failover de escrita**: `PythonMapPartitionsExec` processa cada partição em streaming direto nos executors Ballista via `PhysicalNodeCodec` autenticado com HMAC-SHA256; cache de líder ativo (`ACTIVE_LEADER_CACHE`), retry de escrita Avro/Parquet/CSV/JSON e `WriteCommitLedger` (`commitId` / `spark.rust.write.commitId`) garantem escritas idempotentes na perda de líder.
- **Diferenças arquiteturais aceitas**: `EXPLAIN` descreve os operadores do DataFusion em vez de Catalyst/codegen JVM; ordem das linhas sem `ORDER BY` é própria e estável; collations Unicode usam ICU4X (o Spark usa ICU4J), podendo haver diferenças pontuais de tabela ICU fora da matriz auditada.
- As APIs `SparkContext`/RDD não fazem parte do Spark Connect.
  `python/spark_rust_rdd.py` cobre a parte comum sobre DataFrames
  (`import spark_rust_rdd; spark_rust_rdd.install()` dá `spark.sparkContext`
  e `df.rdd`): `parallelize`, `textFile`, `broadcast`, `map`/`flatMap`/
  `filter`/`mapPartitions`, `reduceByKey`/`groupByKey`/`aggregateByKey`,
  joins, `distinct`, `sortBy`, `collect`/`count`/`reduce`/`take`, `toDF` e
  outros, distribuídos via `mapInPandas`, além de acumuladores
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
