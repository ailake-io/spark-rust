# Spark 4.3.0 function inventory

Generated from Apache Spark's version-pinned SQL built-in and PySpark functions reference pages. These rows inventory the Spark surface; they do not claim every entry works. Only behavior exercised by repository tests is called tested, and those tests are not a complete Spark differential suite. `datafusion_default_registered_no_spark_parity_evidence` and `datafusion_spark_provider_registered_no_spark_parity_evidence` mean a provider is registered but has no evidence of Spark parity. `native_implementation_registered_no_spark_parity_evidence` and `native_alias_registered_no_spark_parity_evidence` mean Rust code or an alias exists without tested Spark behavior. `python_api_wrapper_only` means only a PySpark API entry is identified, not native Connect execution. None count as ready. Partial statuses mean a known implementation has known gaps; `coverage_audit_required` means implementation and behavior have not yet been established.

The provider inventory includes 99 custom providers from `datafusion-spark` 56.0.0 and 226 exact function names from DataFusion 56's default scalar, nested/higher-order, and aggregate registration vectors. Fifteen names occur in both sets, giving 310 unique names across 325 source records. `NativeSession` calls `with_default_features()` followed by `with_spark_features()`; the latter may override same-name defaults. These provider counts are audit inputs only; registration is not counted as Spark support.

- `datafusion-spark 56.0.0: 99 custom function providers registered; runtime semantics still require audit`
- `spark_sql_builtin: 573 entries, 24 categories` (refreshed from the pinned Spark docs)
- Current SQL status (counts recomputed from the CSV on 2026-12-24): 255 partial; 142 coverage audit required; 58 native implementations audit pending; 58 DataFusion defaults and 47 `datafusion-spark` providers have no Spark parity evidence; 9 native behavior cases and 2 alias cases are labeled tested; 2 additional native/alias registrations still have no parity evidence. These labels do not certify full parity. `exists` and `forall` now have focused SQL tests for NULL logic, empty arrays and lambda forms. `array_contains` covers NULL logic, empty arrays, NaN, INT-to-DOUBLE coercion and rejection of INT/STRING comparisons in SQL/Connect; nested equality and local limits remain partial. `array_sort` comparators can explicitly place NULL elements first or last in SQL/Connect; complex element ordering and comparator coercion remain partial. `avg` covers INT and DECIMAL result types, grouped SQL/Connect forms, NULL-only/empty global inputs, and grouped NULL skipping; overflow/precision boundaries and broader differential parity remain partial. `months_between` covers default 8-digit rounding, `roundOff=false`, reversed sign, same-month-end and NULL; timestamp parsing/timezone and coercion remain partial. `schema_of_json` covers nested inference, array-object field merging and `primitivesAsString`; DDL/options and parser edges remain partial. `concat` now has a native Rust override for string/numeric, binary and homogeneous array inputs with Spark NULL propagation; SQL/Connect cover the tested overloads, while mixed array coercion and complex element arrays remain partial. `concat_ws`, `contains`, `length`, `left`, `right`, `startswith`, trim/btrim, cardinality/size, aggregate/reduce, greatest/least, reverse and substring/substr have focused SQL coverage for the behaviors listed in their catalog rows. `any`, `some`, `every`, `bool_or` and `bool_and` now have SQL coverage for mixed values, NULL-only groups and empty global input. `any_value` covers its optional constant NULL policy, type preservation, invalid options, cumulative frames and sliding numeric RANGE frames with NULLs; distributed state and broader Spark differential parity remain pending. `grouping(col)` covers GROUPING SETS/CUBE bits and composition with `grouping_id`. `regexp_count` and `regexp_substr` cover Unicode, zero-width/lookahead, empty/no-match, NULL and invalid regex behavior. `regexp`, `regexp_like` and `rlike` cover aliases, Unicode, NULL and invalid patterns. `regexp_replace` also covers scalar evaluation against empty input batches. `isnull`/`isnotnull` cover typed and untyped NULL, non-NULL inputs and arity errors. `current_date` and `current_timestamp` cover bare and parenthesized forms, repeated-value stability, output types and configured session timezone; timestamp precision overload and absolute timezone boundaries remain pending. Full Java Pattern dialect parity remains open. `date_diff` is now directly exercised alongside `datediff`. `date_trunc` uses a native Rust override and covers LTZ/NTZ semantics, timestamp precision, negative epochs, NULL unit/timestamp, São Paulo DST gaps, Los Angeles overlap offsets, and STRING/DATE coercion with runtime timestampType changes. `convert_timezone` covers session timezone, NTZ typing, NULL propagation and New York DST gaps/overlaps; `make_timestamp(date, time, timezone)` remains LTZ when the session default is NTZ. `time_to_micros`, `time_to_millis` and `time_to_seconds` cover TIME(6)/(9), truncation, NULL and day bounds. LIKE/NOT LIKE tests cover wildcards, NULL logic, case sensitivity and arbitrary `ESCAPE` characters. `dayname` and `weekday` cover abbreviated names, Monday-zero numbering and NULL. `char_length` now aliases `length` and covers Unicode code points, trailing spaces and binary byte counts. `format_number` covers HALF_EVEN, exact binary DOUBLE rounding, negative zero, NaN/infinity, basic patterns and the default for an empty pattern; advanced DecimalFormat patterns remain partial. `levenshtein` covers threshold boundaries and Unicode, while its threshold path still computes the full distance. `quote` and `soundex` cover Spark escape/byte behavior. `split` covers limit, zero-width/empty patterns and invalid regexes; Java regex parity remains partial. `split_part` covers positive/negative indices, zero-index errors, empty/missing delimiters, Unicode and NULL. `url_encode`, `url_decode` and `try_url_decode` cover Java UTF-8 form semantics, reserved characters, malformed escapes, invalid UTF-8 replacement and NULL; Connect/PySpark frontend serialization remains unaudited. `time_from_seconds(DECIMAL)` now keeps exact nanosecond arithmetic before TIME(6) truncation and rejects sub-nanosecond precision. `bit_length`, `octet_length`, `replace`, `map_entries`, `map_keys`/`map_values`, `first`/`last`, `mode(col[, deterministic])`, `regexp_instr`, `regexp_replace`, `instr`, `overlay`, `locate`/`position`, `try_add`, `grouping_id`, `mode() WITHIN GROUP`, `map_contains_key`, `date_from_unix_date`, `from_unixtime`, `regexp_extract`/`regexp_extract_all`, `str_to_map`, `map_filter`, `map_zip_with`, `transform_values`, `zip_with`, `transform_keys`, `to_date`, `try_divide`, `conv`, calendar extraction and `weekofyear` now have focused subset tests; their catalog rows spell out the remaining gaps. `get_json_object`, `json_array_length` and `json_object_keys` now have SQL/Connect tests for paths, arrays/objects, invalid JSON, NULL and multirow evaluation; broad JSONPath remains partial. Native `from_json` parses constant DDL schemas into nested Arrow structs/arrays/maps and primitive values; SQL/Connect tests cover PERMISSIVE and FAILFAST modes per row, malformed JSON, schema-type failures and Spark's default `allowSingleQuotes=true` (including disabling it). Spark JSON built-ins reject DROPMALFORMED, which the engine also rejects. `allowNumericLeadingZeros` também tem teste com o padrão estrito e o modo habilitado; `allowComments` ignora comentários de linha/bloco fora de strings e preserva `//` dentro do texto; `allowUnquotedFieldNames` testa chaves não citadas em structs aninhados e nomes Unicode; `allowBackslashEscapingAnyCharacter` aceita e remove a barra de escape para escapes JSON não padrão; `allowNonNumericNumbers` (padrão Spark `true`) converte `NaN` e aliases `INF`/`Infinity` para DOUBLE não finito e pode ser desligado; `allowUnquotedControlChars` trata todos os controles ASCII U+0000–U+001F em strings como escapes Unicode. As opções `multiLine`, `encoding` e `lineSep` são ignoradas como Spark documenta para funções JSON. `columnNameOfCorruptRecord` preenche o campo STRING configurado para JSON sintaticamente inválido e para campos incompatíveis com o schema, preservando os demais campos válidos. Outras opções Jackson, TIME preserva a precisão declarada de 0–9 dígitos em Arrow TIME64 e `timeFormat` testa `HH.mm.ss`; `timestampNTZFormat` testa `dd/MM/yyyy HH.mm.ss`; TIMESTAMP_NTZ aceita ISO local e trunca para microssegundos; TIMESTAMP_LTZ, letras de padrão de data/hora além dos subconjuntos testados, escalas DECIMAL negativas e serialização do builder Python seguem parciais; DATE aceita datas ISO `yyyy-MM-dd` e `dateFormat` `dd/MM/yyyy`; BINARY decodifica Base64 e payload inválido vira NULL no modo permissivo; DECIMAL(p,s) materializa tokens exatos em Decimal128 com arredondamento HALF_UP na escala definida; Connect também testa DATE, BINARY, DECIMAL, TIME(6), TIME(9), `dateFormat`, `timeFormat`, `timestampNTZFormat` e TIMESTAMP_NTZ. Um teste Connect também envia `from_json` como `UnresolvedFunction` com mapa de opções no plano. `percentile` and its array overload use exact weighted interpolation; `approx_percentile` and `percentile_approx` use a native Greenwald-Khanna summary for numeric inputs. Accuracy, interval/TIME and distributed memory parity remain open. No count here claims full Spark differential parity.
- `  Aggregate Functions: 93`
- `  Window Functions: 10`
- `  Array Functions: 25`
- `  Collection Functions: 20`
- `  STRUCT Functions: 2`
- `  Map Functions: 9`
- `  Date, Time and Timestamp Functions: 99`
- `  Mathematical Functions: 67`
- `  String Functions: 87`
- `  Conditional Functions: 11`
- `  Hash Functions: 7`
- `  CSV Functions: 3`
- `  JSON Functions: 7`
- `  XML Functions: 12`
- `  URL Functions: 5`
- `  Bitwise Functions: 13`
- `  Conversion Functions: 14`
- `  Predicate Functions: 21`
- `  Misc Functions: 26`
- `  Generator Functions: 9`
- `  Table Functions: 2`
- `  Variant Functions: 19`
- `  Geospatial ST Functions: 5`
- `  Vector Functions: 7`

Os geradores `explode`, `explode_outer`, `posexplode` e `posexplode_outer`
possuem reescrita nativa para arrays diretos na lista `SELECT` do SQL local.
No Connect Project, os quatro aceitam uma coluna `ARRAY` ou `MAP` direta. O SQL expõe
`pos`/`col` zero-based para arrays e `pos`/`key`/`value` para mapas em
`posexplode`. SQL local expande construtores MAP e projeções diretas de MAP em
subqueries/CTEs; variantes outer preservam mapa NULL/vazio com uma linha de
saída nula. Connect alinha `map_keys`, `map_values` e as posições zero-based e
preserva a saída nula de MAP NULL em `explode_outer`. SQL local também reconhece
colunas MAP a partir do schema de tabelas registradas; múltiplos geradores e
paridade completa de diagnósticos continuam pendentes.
- `pyspark_sql_functions: 568 entries, 28 categories`
- Current status (counts recomputed from the CSV on 2026-12-24): 231 coverage audit required, 163 Connect native behavior tested, 60 Connect behavior unverified, 74 Python API wrapper only, 38 partial native Rust, 1 native alias behavior tested and 1 partial native subset tested. Tested labels cover only the cases recorded in the catalog. New Connect batches now pass for
  `ifnull`, `when` (including mixed INT/DOUBLE coercion), `split`, `split_part`,
  `substring_index`, `translate`, `levenshtein`, `date_add`/`date_sub`, `format_number` float edge cases, and
  `time_from_micros`/`millis`/`seconds` including exact DECIMAL conversion; the catalog
  records the tested cases and remaining wrapper/coercion gaps. `exists` and `forall` now have focused
  Connect element/index lambda and NULL behavior coverage. JSON SQL functions and `from_json` now have server-side Connect tests for nested values/paths, invalid input and NULL; client-side PySpark serialization and full JSON options remain open. `concat` has Connect coverage for array and numeric/string overloads; PySpark frontend serialization remains unverified. `concat_ws` has a
  focused server-side Connect test; Python frontend serialization is unverified. `avg` covers INT/DECIMAL result types and NULL/empty global inputs; `sum` covers integer/decimal widening and NULL/empty input; exact and approximate percentiles cover scalar/array percentages, frequency/accuracy cases and output types. `months_between` covers rounding, reversed sign, same-month-end and NULL; `schema_of_json` covers nested inference, `primitivesAsString` and invalid inputs. Their Python frontend serialization and untested coercion/edge cases remain partial. `array_contains` adds INT-to-DOUBLE coercion and rejects incompatible INT/STRING; `left` covers STRING/BIGINT lengths and NULL, with client serialization still unverified.
  `locate` and `position` now have focused Connect tests for argument order,
  start offsets, overlapping and Unicode matches, empty/not-found results,
  NULLs and INT32 output; Python frontend serialization and collations remain
  pending.
  `bool_or`, `bool_and`, `some` and `every` now have focused Connect tests for
  mixed values, NULL-only groups, empty global input and BOOLEAN output.
  `any_value` covers omitted/true/false NULL policies, preserved types, a
  cumulative window frame and rejection of nonconstant options; sliding window
  frames remain unverified; `grouping(col)` covers CUBE bits and its
  composition with `grouping_id`. `regexp_count` and `regexp_substr` have
  focused Unicode, NULL and regex boundary tests. `regexp`, `regexp_like` and
  `rlike` cover Connect match/no-match, Unicode, NULL and invalid patterns;
  `isnull`/`isnotnull` cover typed/untyped NULL, non-NULL values and arity
  errors. `current_date` and `current_timestamp` cover output types, repeated-
  value stability and configured session timezone. PySpark client serialization,
  timestamp precision overloads, absolute timezone boundaries and the full Java
  regex dialect still need separate verification.
  `startswith`, `endswith` and `contains` have focused Connect string/binary tests;
  collation and Python frontend serialization remain partial.
  `bit_length` and `octet_length` have focused server-side Connect tests for
  UTF-8/binary byte counts, NULL propagation and INT output; frontend
  serialization remains unverified. `replace` has a server-side Connect test
  for omitted replacement, Unicode matching and NULL propagation; Python
  frontend serialization and non-binary collations remain pending.
  `regexp_replace` tests 1-based positions by Unicode code point, all-match
  replacement and NULLs; Java regex/replacement behavior and PySpark client
  serialization remain pending. `map_entries` tests the unordered key/value
  struct array, empty/NULL maps and Connect schema. `map_filter`, `map_zip_with`
  and `transform_values` now have server-side Connect subset tests; `map_contains_key`
  and `date_from_unix_date` also have focused server-side tests; `from_unixtime`,
  `regexp_extract`/`regexp_extract_all` and `str_to_map` now have Connect tests; client
  serialization and wider type/coercion parity remain pending. `grouping_id`
  now has SQL and Connect tests for grouping sets, bit positions and mismatch
  errors, with Python serialization still unverified. `mode` tests deterministic
  tie-breaking, NULLs and an empty global aggregate; client serialization and
  complex types remain pending. New focused Connect tests exercise `char_length`,
  `format_number`, `quote`, `soundex`, calendar names, `date_diff`, session-zone
  `date_trunc`, clock aliases, `array_sort`, `count_if`, `first`/`last`, and
  `collect_list`/`collect_set`; each catalog row describes the tested subset and
  remaining client/coercion or distributed gaps. `ifnull` and `when` remain
  unverified pending test execution. `regexp_instr` now has SQL-level Unicode
  code-point position coverage but remains Connect-unverified. `left` and
  `right` have focused Connect tests for Unicode and negative lengths;
  `conv` covers bases, signs, NULLs, ANSI overflow, and confirms that leading whitespace stops parsing while trailing whitespace preserves the valid prefix; Decimal/complex coercions and non-ASCII digit parity remain pending. `try_divide` covers DOUBLE
  output, zero divisors and NULLs; `to_date` covers DATE output, explicit/default
  patterns and Spark's two-digit year window; Python wrapper serialization for
  these functions and `left`/`right` remains unverified. The trim family has focused
  SQL tests, including BINARY `btrim`, and a server-side Connect test for default
  and custom trim sets plus NULL propagation; PySpark frontend serialization
  remains unverified. `reverse` also has a server-side Connect test for UTF-8,
  arrays and BINARY, while its Python frontend serialization remains pending.
  `substring` and `substr` now have focused server-side Connect tests for string
  and binary slicing, positions, and NULLs; Python frontend serialization remains
  pending. `instr`, `overlay` and `try_add` now have focused Connect tests; their
  subset behavior is recorded as partial, with coercion/type coverage and Python
  client serialization still pending.
  Calendar/epoch coverage now includes SQL and Connect tests for `last_day`, `next_day`, `trunc(date, fmt)`, `from_utc_timestamp`, `to_utc_timestamp`, `unix_micros`, `unix_millis` and `unix_seconds`. These tests cover date boundaries, leap dates, NULL propagation, timezone offsets, DST transitions, negative epochs and nanosecond-unit truncation; broader coercion and Python frontend serialization checks remain open.
  `collect_list` and
  `collect_set` now have partial native Rust aggregate implementations; the
  timestamp epoch constructors have focused SQL tests. Connect `struct` now
  preserves names of input columns in a focused test; Connect `add_months`,
  `array_repeat` and `transform`, plus SQL `array_repeat` and `array_sort`, have
  focused subset tests. The SQL AST casts unsuffixed integral literals within
  `i32` range to Spark INT and preserves `ORDER BY` ordinals and `LIMIT` values;
  coercion and edge-case work for individual functions remains pending.
- `  Normal Functions: 6`
- `  Conditional Functions: 9`
- `  Predicate Functions: 9`
- `  Sort Functions: 6`
- `  Mathematical Functions: 62`
- `  String Functions: 73`
- `  Bitwise Functions: 7`
- `  Date and Timestamp Functions: 86`
- `  Hash Functions: 7`
- `  Collection Functions: 18`
- `  Array Functions: 25`
- `  Struct Functions: 2`
- `  Map Functions: 9`
- `  Aggregate Functions: 84`
- `  Window Functions: 10`
- `  Generator Functions: 7`
- `  Partition Transformation Functions: 5`
- `  CSV Functions: 3`
- `  JSON Functions: 7`
- `  VARIANT Functions: 17`
- `  XML Functions: 12`
- `  URL Functions: 5`
- `  Misc Functions: 27`
- `  Datasketch Functions: 39`
- `  Geospatial ST Functions: 5`
- `  Vector Functions: 7`
- `  UDF, UDTF and UDT: 7`
- `  Table-Valued Functions: 14`

## API RDD do PySpark

[`pyspark_rdd_api.csv`](pyspark_rdd_api.csv) lista os 106 métodos documentados
em `pyspark.RDD` no Spark 4.3.0 e compara seus nomes com a API atual de
`engine-rdd`. O catálogo atual tem 106 métodos: 102 estão classificados como
subconjuntos locais testados; as quatro saídas Hadoop genéricas estão
implementadas e testadas pelo plugin JVM, mas não pelo motor nativo Rust. Esse
rótulo não certifica assinatura, todos os overloads,
fronteiras de tipos/erros nem execução distribuída. As diferenças comprovadas e
os limites por método estão descritos nas linhas do CSV. Até agora foram
validados em Spark 4.3.0 os hashes portáteis de agregações por chave,
`partitionBy`, `cogroup`, `groupWith`, joins e `subtractByKey` no perfil
CPython 3.10. O particionador explícito `PySparkSipHash13Partitioner` cobre
workers CPython com SipHash-1-3 e `PYTHONHASHSEED=0`. Veja o
[relatório RDD](../../docs/pt/rdd-siphash13-2026-12-26.md). `reduce`, `fold` e `aggregate` cobrem partições vazias,
entrada vazia e cópias independentes de `zeroValue`; retries, spill e scheduler
distribuído continuam fora do motor RDD local.
`checkpoint()` agora usa um diretório configurável
via `set_checkpoint_dir`, materializa um formato interno Rust e corta a linhagem;
serialização intercambiável com Spark e materialização lazy ainda faltam.
`barrier().mapPartitions` tem sincronização e
`allGather` local entre partições; coordenação distribuída entre workers ainda
falta. `saveAsSequenceFile` escreve SequenceFile V6 sem compressão no filesystem
local para tipos Rust que implementem `HadoopWritable`. As APIs genéricas
`saveAsHadoopFile`, `saveAsHadoopDataset`, `saveAsNewAPIHadoopFile` e
`saveAsNewAPIHadoopDataset` rodam apenas pelo plugin JVM, com as classes Hadoop
que o Spark fornece; não são suporte nativo de `engine-rdd`. O subset testado
está em `docs/pt/auditoria-paridade-2026-12-25.md`. `saveAsPickleFile` grava
SequenceFile V6 com valores Pickle protocol 3 em lotes Java-serializados sem
JVM; exige `Serialize` e não reproduz bytes do CPython nem tipos Python
arbitrários. Codecs de compressão, filesystems Hadoop e `OutputFormat`
arbitrários continuam fora do suporte nativo.
`cache`, `persist` e `unpersist` agora têm teste para reutilização das partições
materializadas e recomputação após limpar o cache; semântica permanece local e
MEMORY_ONLY. `sample()` rejeita frações negativas e mantém a tolerância superior
Bernoulli do Spark. `cartesian()` testa ordem dos pares, partições com entrada
vazia e rejeição de produto de partições acima de `Int.MaxValue`; ainda é uma
operação do executor local, sem shuffle distribuído.
`treeAggregate` e `treeReduce` cobrem valores iniciais mutáveis, entrada/partições
vazias, depths 1/4 e rejeição de depth 0; layouts de árvore e shuffle distribuídos
continuam sem verificação.
`coalesce` agora distribui ranges contínuos com limites `floor(i*n/m)` como Spark,
e testa entradas vazias, aumento sem shuffle e `shuffle=true`; a execução continua
local. `subtractByKey` testa chaves repetidas, valores preservados, entradas vazias,
partições e layout por `portable_hash` de PySpark 3.10; o shuffle local é reutilizado
entre actions. A variante explícita `subtract_with_siphash13` teve placements
comparados ao Spark 4.3.0/CPython 3.11.3, e `PySparkHashProfile::detect()` /
`PySparkAutoPartitioner` selecionam automaticamente o perfil SipHash-2-4 (3.10)
ou SipHash-1-3 (3.11+) conforme a versão do Python ativa. Retries, spill e shuffle distribuído
continuam pendentes.
`combineByKey` testa `createCombiner`, `mergeValue` e `mergeCombiners` distintos,
chaves em múltiplas partições, entradas vazias e layout `portable_hash` para
strings. Callbacks Python, retries e ordenação do merge distribuído permanecem
fora do subset validado.

Fonte: <https://spark.apache.org/docs/4.3.0/api/python/reference/api/pyspark.RDD.html>

## API DataFrame do PySpark

[`pyspark_dataframe_api.csv`](pyspark_dataframe_api.csv) cataloga 212 assinaturas
em 11 classes, incluindo `DataFrame`, `GroupedData`, `DataFrameReader/Writer`,
`DataStreamReader/Writer`, `TableArg` e operações cogrouped. Os links apontam
para as referências oficiais Spark 4.3.0; `rust_evidence` identifica o caminho
Rust observado sem afirmar paridade. O CSV atual tem 198 entradas classificadas
como subconjunto nativo testado e 14 classificadas como API cliente, API nativa
parcial, execução Python/externa ou SQL local. Essa classificação não equivale a
cobertura total: métodos de streaming, conectores, serialização do frontend,
limites locais, schemas, erros e execução em múltiplos workers ainda precisam ser
verificados por método e por argumento. `DataFrame.agg` now has subset coverage for global aggregates, NULL/empty inputs
and result types; `GroupedData.agg` covers sum/count/avg across NULL and ordinary
keys plus empty input schema; shortcut `count/sum/avg/min/max` methods have
subset tests for aliases/types, NULL groups and empty input; `crossJoin` tests Cartesian multiplicity and schema for non-empty and empty results; `limit` tests bounds and negative-input errors; and
`DataFrameNaFunctions.replace` tests string/numeric/NaN/NULL replacements and
subset behavior. These tests do not establish full Spark parity. `DataFrame.groupBy`
tem teste Connect focal para chaves NULL, aliases, `count` e `sum`; outras agregações e formas de
agrupamento seguem sem validar. `select`, `filter`/`where` e `withColumn` têm
teste Connect focal para predicados NULL, aliases, substituição/adição de coluna
e schema. `selectExpr` agora aceita Expressão SQL serializada em Connect e tem
teste para expressão aritmética com alias e NULL tipado; Dialeto Spark completo
e serialização cliente ainda são parciais. `toDF` testa nomes por posição,
preservação de dados/schema e aridade, com texto de erro diferente. `offset`
cobre limites não negativos em uma entrada ordenada. `withColumnRenamed` cobre renomeação básica, preservação de valores e
schema, nome ausente como no-op e resolução case-insensitive padrão; schemas de
saída com nomes duplicados são rejeitados pela validação de projeções atual do
DataFusion. `crosstab` cobre ordenação de pivôs, contagens, NULL, nomes numéricos, backticks e limite 10.000; `repartition` cobre round-robin e hash Murmur3 para tipos primitivos selecionados, com decimal/complexos seguem pendentes. `repartitionById` agora tem teste de subset para roteamento explícito por ID; hash por expressões simples continua sem suporte no caminho Connect verificado. `repartitionByRange` tem teste local de ranges e empates, com limites de tamanho e diferenças de bounds amostrados/layout do Spark; serialização do cliente Python permanece sem validação. `fillna` e `dropna` têm testes Connect para NULL/NaN, subsets, limites
de validade e tipos incompatíveis ignorados. `distinct` cobre deduplicação em
todas as colunas e chaves NULL. O Join `using_columns` cobre INNER/LEFT/SEMI/ANTI
em subconjuntos; RIGHT/FULL com nomes não chave repetidos falham na camada de
schema e permanecem como lacuna conhecida. `unionByName` cobre ordem do schema,
colunas exclusivas e padding de NULL tipado, com análise parcial restante.
`DataFrameWriterV2` `create`, `append` e `createOrReplace` têm teste Connect
focal para tabelas de memória de sessão, incluindo rejeições de duplicata/schema
sem alteração da tabela; caminhos e as demais operações WriterV2 seguem parciais.
`DataFrame.drop` tem testes Connect para nomes literais com ponto, coluna ausente,
resolução case-insensitive e case-sensitive, remoção de todos os nomes duplicados
equivalentes e expressões simples ambíguas; expressões qualificadas/aninhadas e
serialização do cliente Python seguem pendentes. `DataFrameReader.csv` tem teste
para header, separador, `nullValue`, quoting/escape e rejeição de encoding fora do
subset UTF-8. `DataFrameWriter.csv` cobre header, separador, quoting e NULL; opções
CSV fora do subset e opções JSON/Parquet são rejeitadas explicitamente.
`DataFrameWriter.text` testa bytes UTF-8 exatos, NULL como linha vazia, rejeição de
`lineSep` vazio e schema não-string, framing gzip e append com nova parte; codecs
fora de gzip, `partitionBy`/`sortBy` e paths remotos continuam pendentes.
`DataFrameReader.json` testa JSON Lines, inferência padrão e schema explícito com
`inferSchema=false`; `multiLine=true` e opções não suportadas são rejeitadas para
não interpretar arrays JSON como registros Spark multilinha. Opções Jackson e
serialização de opções pelo frontend PySpark permanecem parciais.
`DataFrameReader.text` testa separadores LF/CRLF/CR, `wholetext`, diretórios,
arquivos escondidos e união de caminhos; ordem sem `sort` não é garantida e
`lineSep` ainda é rejeitado pelo Connect nativo.
`DataFrame.sort`/`orderBy`
agora também cobrem múltiplas chaves e opções de ordem
de NULL no teste Connect; ordinais e formas da API Python continuam pendentes.
`mapInArrow`, `mapInPandas`, `GroupedData.applyInPandas`
e `GroupedData.applyInArrow` têm execução parcial por relações Connect e workers
Python locais; callbacks reais passaram nos testes com dependências em
`crates/engine-connect/python-requirements.txt`. Stateful grouping,
`additional_includes` e scheduler distribuído permanecem pendentes.
`DataFrame.checkpoint`
agora grava snapshots Arrow duráveis no filesystem local configurado por
`SPARK_RUST_CHECKPOINT_DIR` ou `ConnectSession::set_checkpoint_directory`; o
arquivo salvo rompe a linhagem para o `CachedRemoteRelation` retornado.

Fonte: <https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/dataframe.html>

## MLlib e GraphX

[`spark_ml_graph_api.csv`](spark_ml_graph_api.csv) cataloga 163 recursos de
pipelines, transformers, classificação, regressão, clustering, recomendação,
features, estatística, `spark.mllib` e GraphX, com fonte oficial por linha. As
APIs clássicas `spark.ml`/`spark.mllib` usam Scala/JVM no Spark, mas muitos
algoritmos e formatos de modelo podem ser portados para Rust; GraphX também tem
uma API Scala/JVM, enquanto os algoritmos de grafo podem ser reimplementados
nativamente. O status `missing_native_rust` indica ausência de implementação
observada no workspace, não que o recurso necessariamente exija plugin JVM.
Noventa e uma linhas já têm suporte parcial: vetores ML densos/esparsos, núcleos locais
Tokenizer, RegexTokenizer, NGram, StopWordsRemover, StringIndexer, StringIndexerModel, IndexToString, Binarizer, ElementwiseProduct, KMeans, MaxAbsScaler, MinMaxScaler,
Normalizer, StandardScaler, Imputer e Multinomial Naive Bayes em `engine-ml`. Vetores têm estruturas, operações e conversão lógica
`VectorUDT`; faltam integração DataFrame/Arrow e paridade total de persistência
e bordas. KMeans e Naive Bayes oferecem algoritmos locais, mas ainda não as APIs
Estimator/Model DataFrame, integração de treinamento distribuído ou persistência
Spark; variantes adicionais do Naive Bayes também permanecem sem suporte. O Imputer local oferece mean/median/mode, marcador configurável e transformação
densa/esparsa por coordenada, mas não substitui o Estimator/Model Spark em colunas
escalares. MaxAbsScaler, MinMaxScaler e Normalizer têm núcleos locais sobre `MlVector`,
mas não os respectivos Estimator/Model DataFrame, parâmetros completos,
persistência ou integração Arrow. O MaxAbsScaler mantém a esparsidade e usa
escala unitária em features zero. Normalizer aplica Lp normalização, preservando vetores esparsos e retornando vetor zero inalterado. ElementwiseProduct aplica o produto Hadamard local e preserva índices esparsos inclusive em produtos zero/NaN. O MinMaxScaler local ajusta e aplica mínimos/máximos por feature em `MlVector`,
mas não é o Estimator/Model DataFrame Spark nem implementa seus parâmetros,
persistência ou integração Arrow. O catálogo atual tem 163 linhas e todas usam `partial_native_rust`. Esse status
é amplo: há implementações locais e vários caminhos Connect verificados, mas não
certifica cada parâmetro, classe, frontend, persistência ou execução distribuída.
As notas específicas de cada linha devem prevalecer sobre descrições históricas.
O Binarizer local usa comparação estrita com o threshold e trata zeros implícitos
em vetores esparsos; a integração DataFrame e os parâmetros multi-coluna ainda
faltam. Tokenizer, NGram, CountVectorizer, HashingTF, FeatureHasher, IDF,
OneHotEncoder, PolynomialExpansion, RobustScaler, VectorAssembler, VectorSizeHint,
VectorSlicer, VectorIndexer, Bucketizer, DCT, QuantileDiscretizer, PCA,
VarianceThresholdSelector, Interaction e ChiSqSelector agora têm núcleos locais; as APIs DataFrame, metadados
e persistência Spark seguem pendentes.
O `ChiSqSelector` local calcula teste de independência Pearson por feature, trata
cada valor numérico distinto como categoria e inclui zeros implícitos de vetores
esparsos. Suporta `numTopFeatures`, `percentile`, `fpr`, `fdr` (Benjamini-Hochberg)
e `fwe`, com índices finais em ordem original. O cálculo é local em memória e
usa função gama implementada em Rust; diferenças de arredondamento de p-valores
em relação ao Apache Commons Math, APIs DataFrame, metadados e persistência
Spark continuam fora do escopo atual.

O CSV de ML/Graph foi reconciliado com o workspace e contém 163 entradas. O
status único `partial_native_rust` não significa que todas falhem nem que todas
tenham evidência equivalente; cada nota registra o escopo comprovado e o gap
restante. A paridade integral ainda depende de revisar classe, parâmetros,
metadata, persistência e runtime distribuído.

Fontes: <https://spark.apache.org/docs/4.3.0/ml-guide.html> e
<https://spark.apache.org/docs/4.3.0/graphx-programming-guide.html>

`mask()` foi implementada no motor SQL Rust e fica disponível para chamadas SQL/Connect. Aceita texto e até quatro substituições constantes; as categorias Lu, Ll e Nd do Unicode escolhem maiúsculas, minúsculas e dígitos. Substituições `NULL` preservam a categoria correspondente. A tabela Unicode da crate Rust pode diferir da versão usada por `java.lang.Character` no JDK do Spark.

`startswith()` e `endswith()` estão registradas como funções nativas: comparação literal sensível a maiúsculas sobre strings ou binários, duas entradas e propagação de `NULL`. O teste SQL focado de `endswith` verifica STRING/BINARY, sufixos ASCII/Unicode, sufixo vazio, diferença de caixa e `NULL`; collations explícitas seguem pendentes (`native_sql_endswith_compat.rs`).

`substring_index(str, delim, count)` foi adicionada ao SQL/Connect Rust. Busca delimitador literal sensível a maiúsculas, conta da esquerda para valores positivos e da direita para negativos; contagem zero ou delimitador vazio retorna string vazia; se faltarem ocorrências, preserva a entrada.

`contains(left, right)` procura uma sequência literal de bytes em strings UTF-8 ou binárias e propaga `NULL`, conforme a função Spark 4.3.0.

`instr(str, substr[, start[, occurrence]])` agora cobre ocorrências sobrepostas, busca reversa, índice por ponto de código e as regras de start/NULL. Continua parcial porque o Spark também respeita collations ICU e case-insensitive, ainda sem suporte aqui.

`contains`, `startswith`, `endswith` e `substring_index` ficam como parciais: implementam busca binária sensível a maiúsculas, mas ainda não reproduzem collations explícitas de Spark como ICU ou case-insensitive.

`position(substr, str[, pos])` e `locate(substr, str[, pos])` agora usam busca Rust por pontos de código; início abaixo de 1 e início nulo retornam zero, como no Spark. Mantêm status parcial pela falta de collations explícitas.

O núcleo `QuantileDiscretizer` local em Rust usa quantis empíricos exatos de uma coluna em memória. O Spark 4.3.0 usa sumários distribuídos Greenwald-Khanna; `relativeError` limita o erro de rank e, por isso, valores de split podem divergir localmente dentro dessa faixa. Nulos e NaN não participam do ajuste; `handleInvalid` é aplicado no transform do modelo.
