# Diferencial automático de funções SQL — 2026-12-21

Método: `SHOW FUNCTIONS` no Spark 4.3.0 (591 funções) e todos os exemplos de `DESCRIBE FUNCTION EXTENDED` (1.340), executados via Connect no Spark e no spark-rust, sessão `America/Los_Angeles`. 47 exemplos não determinísticos pulados.

| Resultado | Exemplos |
| --- | ---: |
| Idênticos | 1.126 |
| Spark falha, spark-rust responde (TIME/Avro desligados na referência) | 54 |
| Diferença de valor | 56 |
| Só spark-rust falha | 50 |
| Ambos falham, classe diferente | 7 |

## Falhas reais

1. **`SET` em SQL quebrado**: `SET spark.x=v` dá "Could not find config namespace spark"; `SET`, `SET chave` e `RESET` dão erro de parse. (`spark.conf.set` funciona.) Derruba 25 exemplos.
2. **Timestamps nanos** (`spark.sql.timestampNanosTypes.enabled`, `timestamp_nanos`, `unix_nanos`, `now(9)`): depende de SET; classe de erro difere.
3. **`spark.sql.parser.escapedStringLiterals`**: não suportado; `like`/`ilike`/`rlike`/`regexp`/`regexp_like` com escape falham.
4. **Arrays de intervalo para o cliente** (`percentile`, `approx_percentile`, `percentile_approx` sobre interval): UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION.
5. **`regr_count`** devolve UInt64 (não convertível); deve ser BIGINT.
6. **`map_zip_with`**: tipo do resultado não bate com o schema.
7. **`session_window`** em SQL não funciona.
8. **`window()` em SQL com string de timestamp**: interpretada em UTC, não no fuso da sessão (janelas deslocadas). Mesmo efeito em `window_time`.
9. **Codificação binária de Variant**: metadata com cabeçalho diferente (`0x11` vs `0x01`) e inteiros pequenos como int32 em vez de int8. Valores lógicos iguais, bytes diferentes. ~35 exemplos (`parse_json`, `variant_*`, `to_variant_object`).
10. **`variant_strip_nulls(parse_json('null'))`**: devolve NULL SQL; Spark devolve variant null.
11. **`mode(col, false)`** com empate: escolhe -10; Spark escolhe 0.
12. **`try_avg` de intervalo, `localtime(p)`, `from_avro` sem schema**: classe de erro diferente.

## Diferenças aceitáveis

- `aes_encrypt` (IV aleatório), `unix_timestamp()` (relógio), `grouping`/`grouping_id` sem ORDER BY, `approx_top_k` com empate.
- Último dígito de float: `kurtosis`, `skewness`, `regr_sxx`, `regr_syy`.

## Fora deste diferencial

Wrappers PySpark (`pyspark.sql.functions`, 568), API DataFrame, instruções SQL não-função (DDL/DML/catálogo) e opções de reader/writer não são cobertos pelos exemplos. Itens de streaming, RDD, ML, GraphX, K8s e certificação seguem em `revisao-paridade-2026-12-21.md`.

# Diferencial dos doctests PySpark — 2026-12-21

Método: doctests oficiais do PySpark 4.3.0 executados via Connect nos dois servidores (fuso `America/Sao_Paulo`), contando docstrings em que o spark-rust falha mais exemplos que o Spark.

| Módulo | Docstrings | Spark falha | spark-rust pior |
| --- | ---: | ---: | ---: |
| `functions` | 549 | 20 | 126 |
| `DataFrame`, `Column`, `GroupedData`, reader/writer, `Catalog`, `Window`, session, conf, UDF/UDTF | 275 | 14 | 91 |

Corrigido já: `show()` mostrava timestamps em UTC, não no fuso da sessão (~25 docstrings).

## Sessão, catálogo e configuração
- `spark.conf.set/get/unset` com chave arbitrária (`"key"`, `"my_key"`) derruba o RPC; `unset` de chaves Spark também.
- `CREATE TABLE t (...) USING parquet|csv` sem LOCATION: "Hive formats not supported". Bloqueia tabelas gerenciadas e quase todo `Catalog` (getTable, listColumns, cacheTable, isCached, uncacheTable, tableExists, truncateTable, refreshTable, dropTable, analyzeTable, getCreateTableString).
- `TBLPROPERTIES`, `PARTITIONED BY` em CREATE TABLE, `INSERT ... PARTITION (p=1)`, `recoverPartitions`, `listPartitions`.
- `catalog.createTable`, `dropGlobalTempView`, `dropView`, `listViews` não veem/operam views.
- `CREATE FUNCTION` (SQL UDF) não parseia; `getFunction`.
- `df.cache()/persist()/unpersist()/localCheckpoint()/sortWithinPartitions()` sem argumento derrubam o RPC; `DISK_ONLY_2` recusado.
- `createDataFrame([], schema)` e `emptyDataFrame`: "LocalRelation without Arrow data".
- `spark.udf.register` sem returnType (STRING padrão) e SQL chamando UDF Python registrada.
- `spark.tvf.*`, `spark.sql(..., args)` com DataFrame como parâmetro, `DataFrame.asTable`, UDTF Python (`udtf`, `LATERAL udtf(x)`, nomes `c1:=1`).

## Resolução de nomes
- Colunas com maiúsculas (`"A"`, `df.Y`, `"deptId"`) viram minúsculas e não resolvem.
- Self-join / join com coluna de mesmo nome: `Ambiguous reference` em `join`, `drop`, `eqNullSafe`.
- `colRegex`, `dir(df)`, `upper` em coluna inteira (`columns`), `freqItems` (nome `c1_freqItems`), `groupBy("sales.year")`, `intersect`/`intersectAll` com colunas `c1`.

## Relações não traduzidas
- Subquery escalar/EXISTS/IN de DataFrame (`scalar()`, `exists()`, `isin(df)`, `outer()`), `_joinAsOf`, `lateralJoin` com join à esquerda, `read.json(df)`, `withWatermark`/`dropDuplicatesWithinWatermark` em batch, `observe` (métricas vazias), barrier em mapInPandas/mapInArrow.
- `df.explain()` devolve tabela DataFusion em vez de texto `== Physical Plan ==`.
- `sameSemantics` sempre False.

## Leitura/escrita
- Reader/writer XML; text com schema explícito; opções do reader Parquet.

## Funções (PySpark)
- Faltam: `inline`/`inline_outer`, `stack` multi-coluna, `extract`, `session_window`, `counter_diff`, `call_udf` de UDF registrada, `json_tuple` multi-coluna, `first_value`/`last_value` com ignorenulls, `uuid(seed)`, `hmac` SHA-1/SHA-384/SHA-512, `to_xml` rowTag, `to_json` de tupla, `count(expr("*"))`.
- Errados: `concat` de arrays, `sqrt` negativo (deve dar NaN), `date_part('d')`, `from_json`/`from_csv`/`from_xml` com schema StructType/coluna, `histogram_numeric`, `map_zip_with`, `map_entries`, `mode` com empate, `count_min_sketch`, `to_utc_timestamp('PST')`, `try_avg` overflow, `try_variant_get` binário, `variant_strip_nulls`, `time_bucket`, `assert_true` com mensagem não-string, `udf` com kwargs, `unix_nanos`/`timestamp_ntz(9)`.
- Exibição de intervalos: `1211 mons` em vez de `100 years 11 months`; DAY TO SECOND como `PT131400S`.
- Nomes de coluna divergentes: `any_value`, `first`/`last` (flag), `assert_true`, `~`, `?table?.` em call_function/lpad/rpad/listagg binário, `current_schema()`, `date_add`, defaults de hll/theta/tuple sketches, `hmac`, `instr`, `listagg/string_agg(…, NULL)`, `TRIM(LEADING … FROM …)`, `REGEXP`/`REGEXP_LIKE`, barras de regex duplicadas, `schema_of_csv` com opções, `sign(NaN)`, `SIGNUM`, `SPARK_PARTITION_ID()`, `st_*` defaults, `nanvl` duplicado, `to_unix_timestamp` formato padrão, `make_*_interval`.

## Diferenças aceitáveis
Ordem de linhas sem ORDER BY (distinct, union, crossJoin), RNG de `sample`/`randomSplit`/`sampleBy`, distribuição de `spark_partition_id`, último dígito de float em describe/summary/kurtosis.
