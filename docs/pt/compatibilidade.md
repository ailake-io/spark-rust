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

| Consulta | Spark 4.3.0 (ms) | spark-rust (ms) | DuckDB (ms) |
|---|---:|---:|---:|
| agregação, 10M linhas | 167 | **59** | 74 |
| `GROUP BY` 1.000 chaves, 10M linhas | 242 | **58** | 252 |
| `GROUP BY` 1M chaves, 10M linhas | 1.065 | **181** | 617 |
| join 5M × 1,7M | 983 | **92** | 203 |
| `count(DISTINCT)`, 10M linhas | 308 | **83** | 302 |
| ordenação 10M, `LIMIT 5` | 201 | **87** | 153 |
| janela `row_number()`, 2M linhas | 514 | **152** | 176 |
| `concat` + `LIKE` em strings, 5M linhas | **213** | 405 | 339 |
| CTE + filtro, 20M linhas | **66** | 79 | 374 |
| agregação, 50M linhas | **65** | 171 | 602 |

Como ler:

- O spark-rust foi o mais rápido em 7 das 10 consultas, de 2,3× a 10,7× mais
  rápido que o Spark em agregações, agrupamentos, joins, contagens distintas,
  ordenação e janelas.
- O Spark vence as duas consultas que só varrem `range()` (CTE + filtro,
  agregação de 50M linhas): a geração de código whole-stage junta o gerador e
  a agregação num único laço. Também vence na montagem de strings.
- As entradas vêm de `range()`, que cada engine gera de um jeito; com arquivos
  Parquet a ordem pode mudar.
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
Spark, e um schema explícito dá os bytes exatos. Leitores de arquivo aceitam
`avroSchema`; o Spark Connect também resolve `avroSchemaUrl`. Uma URL HTTP de
schema foi comparada com Spark 4.3.0, incluindo nomes diferentes de record
writer/reader, promoção de `INT` para `BIGINT` e default de campo no reader.
No teste focal do motor Rust, o Connect também lê Avro em object store (`s3://`)
com `basePath` explícito e partição `day=2026`, tanto usando `avroSchemaUrl`
quanto inferindo o schema writer. A leitura de partição remota ainda não foi
comparada diferencialmente com Spark; HTTPS, `file:` e a matriz completa de
opções também precisam dessa comparação. Valores Protobuf
`Any` cujo type URL não está no descriptor set fornecido falham com
`MALFORMED_PROTOBUF_MESSAGE` nos dois motores, como no Spark; registry externo
não faz parte desse comportamento do Spark. Mensagens Protobuf recursivas falham
com `RECURSIVE_PROTOBUF_SCHEMA`, como no padrão do Spark. Arquivos de
descriptor precisam ser arquivos comuns de até 16 MiB; descriptors com
referências que não resolvem são recusados, e uma mensagem pode expandir para
no máximo 100.000 campos.

## Collations Unicode

O motor usa ICU4X para as chaves de ordenação Unicode e os tailorings de locale.
Os testes focais reproduzem `ﬁ = fi` em `UNICODE_CI`, `ß != ss` em `de_CI`, os
casos turcos de `tr_CI`, `contains` sem distinção de acento, `replace` sob
`UNICODE_CI`, `startswith` em dinamarquês, `instr` em turco, a sugestão
`en_USA` e o erro Spark de `locate` com argumento collated. A suíte diferencial verifica sv/da/is/zh para as entradas cobertas; a lista ampla p127 do Spark retornou ordem diferente de consultas com subconjuntos e segue como ressalva para declarar paridade universal. O Spark usa ICU4J e o projeto usa
ICU4X; versões de dados distintas ainda impedem declarar equivalência para
todas as 1.164 collations do Spark.

## Diferenças conhecidas

- **Protocolo Spark Connect 4.3.0**: planos comprimidos ZSTD (`ExecutePlan` e `AnalyzePlan`), execuções reanexáveis (`ReattachExecute`/`ReleaseExecute`), `sameSemantics`/`semanticHash`, `inputFiles`, `htmlString` (`_repr_html_`), `Parse` (CSV/JSON/XML sobre DataFrame), catálogo (`refreshByPath`, `createExternalTable`, `dropView`, ...), `RemoveCachedRemoteRelation` e `GetResources` são atendidos nativamente. Ainda faltam no protocolo Connect: `PipelineCommand` (Spark Declarative Pipelines via Connect; pipelines declarativos existem via API REST da plataforma) e a Python Data Source API (`RegisterDataSource` / `CommonInlineUserDefinedDataSource`).
- **Escala / execução distribuída**: treinamento MLlib ainda coleta no driver (sem persistência cruzada universal de modelos com o Spark); GraphX roda apenas localmente; callbacks Python (`mapInPandas`/`applyInPandas`/RDD) rodam em subprocessos no servidor Connect; failover automático de escrita em troca de líder exige ledger compartilhado.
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
