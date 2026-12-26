# Auditoria de paridade Spark 4.3.0 — 2026-12-25

Sondas novas, no HEAD `4cff88f`, contra o Spark 4.3.0 de referência (Connect na
porta 15003) e o spark-rust (15004), pelo mesmo cliente PySpark 4.3.0. Cada
caso roda nos dois servidores e a saída é comparada linha a linha (valor ou
classe de erro). Cobrem o que os diferenciais anteriores não exercitavam:
comandos SQL, superfície DataFrame/Connect, MLlib e streaming com estado.

Os diferenciais que já estavam em zero continuam valendo (exemplos das 574
funções SQL, suítes s7–s20, DDL, erros q1–q8, streaming). Esta lista é o que
**diverge de fato** fora deles.

## SQL: comandos e sintaxe que o Spark aceita e o spark-rust recusa

Fechados nesta rodada (sonda igual ao Spark, salvo a nota):

- `DECLARE [OR REPLACE] VARIABLE`, `SET VAR` (lista e tupla de subquery), `DROP TEMPORARY VARIABLE`, referência `v`/`session.v`/`system.session.v` com o nome de saída do Spark (`variablereference(system.session.v=5)`), erros `VARIABLE_ALREADY_EXISTS`/`VARIABLE_NOT_FOUND`/`UNRESOLVED_VARIABLE`. Nota: nome igual a coluna é tomado como variável (Spark prefere a coluna).
- `EXECUTE IMMEDIATE` com literal ou variável, `USING` posicional/nomeado, `INTO`; `UNBOUND_SQL_PARAMETER` com o nome `_<offset>` do Spark.
- `IDENTIFIER(...)`, `UNPIVOT [INCLUDE NULLS]`, `ORDER BY ALL`, `SELECT gen(...) AS (x, y)`, `INSERT ... BY NAME`, `NATURAL JOIN`, `LIKE ANY` sobre INT.
- Caminho de VARIANT `v:a.b[1]` (vira `variant_get`, alias do Spark). Nota: dentro de expressão o nome inclui `AS chave` como o Spark.
- `CLUSTER BY`/`DISTRIBUTE BY`/`SORT BY` em SELECT: mesmas linhas; a ordem é global (Spark ordena por partição).
- `INSERT OVERWRITE [LOCAL] DIRECTORY ... USING fmt [OPTIONS]`; forma Hive dá `NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT`.
- `ADD FILE(S)/JAR(S)/ARCHIVE`, `LIST FILE(S)/JAR(S)/ARCHIVE(S)`. Nota: `LIST JARS` mostra `file:` (o Spark mostra a URL do servidor de arquivos).
- `SHOW CURRENT NAMESPACE`.
- `CREATE VIEW ... WITH SCHEMA BINDING|COMPENSATION|[TYPE] EVOLUTION` (modo no DESCRIBE e no SHOW CREATE TABLE; view temporária recusada como no Spark).
- `CREATE TABLE ... CLUSTER BY (cols)` (`clusteringColumns`, `# Clustering Information`, `PARTITIONED BY (cluster_by(...))`).
- `ANALYZE TABLE ... COMPUTE STATISTICS [NOSCAN | FOR COLUMNS | FOR ALL COLUMNS]`: estatísticas de coluna no `DESCRIBE EXTENDED t col` iguais; `Statistics` no DESCRIBE da tabela (bytes dependem do escritor). Uma escrita apaga as estatísticas, como no Spark.
- `SELECT TRANSFORM(...) USING 'script' [AS ...]`.
- UDF/UDTF SQL: `CREATE [OR REPLACE] [TEMPORARY] FUNCTION f(params [DEFAULT ...]) RETURNS tipo | TABLE(...) RETURN ...`, chamada posicional/nomeada com nome de saída do Spark (`f(5, 4)`, `spark_catalog.default.f(1.5)`), `WRONG_NUM_ARGS`, `UNRECOGNIZED_PARAMETER_NAME`, `ROUTINE_ALREADY_EXISTS`, `NON_FOLDABLE_ARGUMENT` em `range(param)`, `DESCRIBE FUNCTION [EXTENDED]`, `SHOW USER FUNCTIONS`. Nota: corpo com chamada recursiva dá `CYCLIC_FUNCTION_REFERENCE` após 16 níveis.
- SQL scripting: `BEGIN ... END` com `DECLARE` local (sombra a variável de sessão e some no fim), `SET`, `IF/ELSEIF/ELSE`, `CASE` simples e de busca, `WHILE`, `REPEAT ... UNTIL`, `LOOP`, `FOR [r AS] query`, rótulos com `LEAVE`/`ITERATE`, `DECLARE EXIT HANDLER FOR SQLEXCEPTION | NOT FOUND | SQLSTATE '...' | CONDIÇÃO`; resultado = última consulta executada; erros `CONTINUE_EXCEPTION_HANDLER`, `INVALID_VARIABLE_DECLARATION.ONLY_AT_BEGINNING`, `INVALID_LABEL_USAGE.DOES_NOT_EXIST`, `INVALID_BOOLEAN_STATEMENT`, `SIGNAL` e `SET VAR` como erro de sintaxe (como o 4.3); posições dos erros relativas ao script. Nota: um erro de sintaxe num comando interno aparece quando ele roda (o Spark recusa o script antes de rodar); contexto `== SQL ==` de linha longa sem a janela `...`.
- `COLLATE` / collations: `expr COLLATE c`, `collate(expr, c)`, `CAST(x AS STRING COLLATE c)` e colunas `STRING COLLATE c` em `CREATE TABLE` (DESCRIBE, SHOW CREATE TABLE, filtros); comparação, `IN`, `BETWEEN`, `LIKE/ILIKE`, `ORDER BY`, `GROUP BY`/`DISTINCT`, `min/max`, `count(DISTINCT)` e funções de texto (`contains`, `startswith`, `instr`, `locate`, `replace`, `split`, `substring_index`, `translate`, `array_contains`...) sob UTF8_LCASE, UNICODE, locais ICU com `_CI/_AI/_RTRIM`; nomes de saída do Spark (`'A' collate UTF8_LCASE`); `typeof`/`collation()`; `COLLATION_INVALID_NAME` com as sugestões do Spark e `COLLATION_MISMATCH.EXPLICIT/IMPLICIT`; `collations()` com colunas em maiúsculas. Notas: a chave UNICODE/locale é aproximada (minúscula + sem acento + desempate por caixa), não a ordenação ICU completa; a colação de coluna é resolvida pelo nome da coluna nas tabelas citadas; elementos de array levam a colação (`collect_list(a)`, `array(a, a)`, `collect_list(a || b)` como `array<string collate null>`) e `collect_set` de string com colação dá `DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE`; em aberto: tipos aninhados com colação em DDL (`STRUCT<x: STRING COLLATE c>`, `ARRAY<STRING COLLATE c>`: erro de parse); API DataFrame com colação (regra no plano lógico, metadado do campo): `filter`/`where`, `==` e comparações, `isin`, `contains`/`startswith`/`endswith`, `like`, `groupBy`, `distinct`, `dropDuplicates`, `orderBy`, join por chave, `F.upper`/`F.concat` com a colação no schema, nome `'x' collate UTF8_LCASE` do literal na projeção final, `INDETERMINATE_COLLATION_IN_EXPRESSION` em `col(a) == col(b)`; `x COLLATE UTF8_BINARY` explícito vence a coluna implícita. Corrigido depois: `collate()` sobre não-string dá `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`; o tipo `string collate X` aparece no schema de consultas e tabelas; `F.collate` na API DataFrame; colação indeterminada como o Spark (`a || b` de coluna UTF8_LCASE com coluna STRING sai `string collate null`; comparação ou `upper` sobre ela dá `INDETERMINATE_COLLATION_IN_EXPRESSION`, antes `a = b` devolvia resultado).
- `TRANSFORM ... ROW FORMAT DELIMITED` na entrada e na saída: `FIELDS TERMINATED BY` (saída dividida como `String.split` do Java, regex), `NULL DEFINED AS`, `LINES TERMINATED BY '\n'`, padrão `\u0001` no lado sem formato, valores complexos em JSON (`[1,2]`, `{"k":1}`), saída tipada com NULL quando não converte; `ROW FORMAT SERDE` dá `UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE` e outro `LINES` dá `INVALID_SQL_SYNTAX.UNSUPPORTED_ROW_FORMAT_LINES_TERMINATED_BY`.
- Nomes com caixa definidos na própria consulta (``SELECT name FROM (SELECT 1 AS `Name`)``, ``AS t(`X`)``) e colunas de `collations()` resolvem sem caixa; coluna qualificada (`t.NAME`) sai com o nome digitado. Campo de struct dentro de expressão sai como `s.c` (`(s.c + 1)`, `upper(s.d)`), como no Spark. Campo de struct resolve sem caixa (`s.b` acha `B`; `FIELD_NOT_FOUND`/`AMBIGUOUS_REFERENCE_TO_FIELDS` com posição, como no Spark).
- `SET -v`: as 345 confs públicas do Spark 4.3.0 (chave, valor atual, descrição, versão), com o valor definido na sessão; `SET k=v` de confs sem efeito no motor (`spark.sql.shuffle.partitions`, `autoBroadcastJoinThreshold`, ...) agora é lido de volta por `SET k`/`conf.get`.

Ainda abertos:

| Caso | spark-rust hoje |
| --- | --- |
| `SET` sem argumento e `conf.getAll` | corrigido: as confs da aplicação (`spark.app.*`, `spark.master`, `spark.sql.warehouse.dir`, `spark.connect.grpc.binding.port`, ...) e as definidas na sessão, por chave; valores de ambiente (id, horários, host) são os nossos. Sem as só-JVM (`spark.driver.port`, `extraJavaOptions`). |

## SQL: o Spark recusa e o spark-rust aceita, ou classe de erro diferente

Fechados: `writeTo` em tabela de arquivo do catálogo de sessão (V1): `replace`/`createOrReplace` dão `REPLACE TABLE AS SELECT` não suportado e `append`/`overwrite`/`overwritePartitions` dão `Cannot write into v1 table`, como o 4.3; `dropDuplicatesWithinWatermark` em batch (`_LEGACY_ERROR_TEMP_3102`) e `TIME` desligado como `AnalysisException`; `UPDATE`/`DELETE`/`MERGE`/`INSERT ... REPLACE WHERE` (`UNSUPPORTED_FEATURE.TABLE_OPERATION`, com a classe Java de cada um), `VERSION|TIMESTAMP AS OF` (`UNSUPPORTED_FEATURE.TIME_TRAVEL`), `CALL` (`UNRESOLVED_ROUTINE`), `SHOW PROCEDURES` (`MISSING_CATALOG_ABILITY.PROCEDURES`), `STORED AS`/`ROW FORMAT` (`NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT`, sem o plano que o Spark anexa), coluna `GENERATED ALWAYS AS` em parquet, `= ANY (subquery)`, `UNION BY NAME`, `TABLESAMPLE` sobre função de tabela (`PARSE_SYNTAX_ERROR` na mesma posição).

Ainda abertos:

- `reflect`/`java_method`/`try_reflect` com classes Java (`Math.abs`, `String.valueOf`): sem JVM falham (ou `try_reflect` dá NULL).
- Erros de análise: o Spark anexa o plano lógico (`'Project ...`) ao texto; nós não. Não comparável: o texto do plano leva ids de expressão (`g#17896101`) que mudam a cada execução no próprio Spark; o mesmo vale para `explain`.

## DataFrame / Connect

- Corrigido: `mapInPandas`/`mapInArrow` com `barrier=True` (os workers das partições já sobem juntos).
- Corrigidos: `groupBy().cogroup().applyInPandas` e `mapInPandas` com pandas 3 (colunas `str` em pyarrow: lote montado por `combine_chunks`); `spark.sql("... {d}", d=df)`.
- Corrigido: tipos `GEOMETRY(srid)`/`GEOGRAPHY(srid)` (struct `srid`/`wkb` com metadado, como o PySpark lê): `st_*`, `typeof`, schema Connect, DDL `GEOMETRY(4326)`, `CAST`, `geometry(any)` em UNION/array, erros de `=`/ORDER/CAST, parquet e tabelas; JSON/CSV/ORC/XML/text recusam como no Spark.
- Escrita Avro e `writeTo(...).using("iceberg")`: o Spark 4.3.0 sem pacote externo também falha (`AVRO_DATA_SOURCE_NOT_ENABLED`, `DATA_SOURCE_NOT_FOUND`); não é divergência.
- `explain` (todos os modos): texto do plano do DataFusion, não do Catalyst.
- Corrigido: erros de tipo de entrada na API DataFrame no texto do Spark, em `select`, `withColumn(s)`, `filter`, `groupBy/agg`, `orderBy`, janelas e join (`array_contains`, `size`, `map_keys`, `sort_array`, `upper`, `sqrt` e matemáticas, `year` e campos de data, `array_max`, `element_at`, `avg`, `concat`, `CASE WHEN`, `IN`, `-col`, `col & col`), antes texto cru do DataFusion; os mesmos no SQL; nome `sort_array(x, true)`. `F.sum` de string soma como DOUBLE e `~col` de string faz o cast para BOOLEAN, como o Spark.
- Corrigido: casts implícitos do Spark (`ImplicitCastInputTypes`) que faltavam, no SQL e na API DataFrame: número/booleano como texto em `substring`/`substr`, `lpad`/`rpad`, `trim`/`ltrim`/`rtrim`/`btrim`, `instr`, `locate`, `left`/`right`, `reverse`, `startswith`/`endswith`/`contains`, `octet_length`/`bit_length`, `to_date(int)`; texto como DOUBLE em `round`/`bround`, `percentile`; texto como BOOLEAN em `bool_and`/`bool_or` e em `&`/`|` do DataFrame; `F.abs/sqrt/upper/lower/initcap/round/pow/substring` passam pelas definições Spark da sessão (antes iam direto às do DataFusion). `log(x)` de um argumento era log10 (o DataFusion); agora é ln como no Spark. `F.expr` aplica as reescritas do SQL (`-x`, `+x`, `substring`, `NOT 'texto'`). Mensagens do Spark para `format_number`, `sha1`/`md5`/`sha2`/`crc32`, `bit_and/or/xor`, `sum(boolean)`, `array_contains` com elemento de outro tipo. `array_position(array<int>, '3')` e `element_at(array, '1' | 2L)` recusados como no Spark (`ARRAY_FUNCTION_DIFF_TYPES`, índice INT). Corrigido depois: `F.expr`/`selectExpr` com `struct(i).i`, `named_struct('a', i).a` e índice de array (`array(i, 4)[1]` era 1-based, agora 0-based como no SQL e no Spark).
- Corrigido: tabela de casts do ANSI do Spark com as mensagens completas (`CAST_WITH_FUNC_SUGGESTION` número→DATE com `DATE_FROM_UNIX_DATE`, DATE→número com `UNIX_DATE`; `CAST_WITH_CONF_SUGGESTION` inteiro→BINARY, data/timestamp→BOOLEAN, BOOLEAN→TIMESTAMP; `CAST_WITHOUT_SUGGESTION` BINARY↔número/data/booleano), também nos casts implícitos de funções (`date(i)`, `to_date(1)`). DATE comparado a número (`dt = 3`, `BETWEEN`, `CASE dt WHEN 3`) dá `BINARY_OP_DIFF_TYPES`; `coalesce`/`nvl`/`ifnull`/`IN`/`CASE`/`if`/`array`/`greatest`/`least` sem tipo comum dão `DATA_DIFF_TYPES` com os tipos do Spark; `<=>`, `IN (...)` e `CASE` com o nome do Spark. `sum`/`avg`/`try_sum`/`try_avg` de TIMESTAMP somam segundos (DOUBLE) como o Spark; `upper(ts)`/`length(ts)` usam o texto do Spark; `to_timestamp(número)` sem desvio de fuso; `date_add`/`add_months`/`last_day`/`trunc`/`next_day` de TIMESTAMP. `UNEXPECTED_INPUT_TYPE` do Spark (tipo pedido e posição do argumento) em `ceil`/`floor`/`round`/`bround`/`sign`/`factorial`/`bin`/`isnan`/`nanvl`/`width_bucket`/matemáticas/`date_add`/`date_sub`/`add_months`/`last_day`/`trunc`/`next_day`/`datediff`/`hour`/`minute`/`second`/`date_format`/`unix_timestamp`/`from_unixtime`/`date_trunc`/`months_between`/`base64`/`make_date`/`stddev`/`variance`, `if(s, ...)` e `ts - 1`; `dt * 2`, `ts div 2` com `BINARY_OP_DIFF_TYPES`. `array(2.5D)`, `struct(2.5D)`, `map(1, 2.5D)`, `array(5 % 2)`, `array(CAST(s AS DOUBLE))` falhavam na execução (nulabilidade do elemento perdida no constant folding); `2.5D`/`1.5F`/`1.5BD` não anuláveis como no Spark. Em aberto: `NOT s` de texto (Spark: cast em execução, `CAST_INVALID_INPUT`; nós: erro de planejamento), texto do overflow de `CAST(ts AS DECIMAL(10,2))` (`1709212272` vs `1709212272.000000`), `1 + (dt = 3)` (o Spark reporta a comparação interna primeiro).

Igual ao Spark nesta rodada: describe/summary, stat (`corr`, `cov`, `crosstab`, `freqItems`, `approxQuantile`, `sampleBy`), na, pivot, cube/rollup, janelas, `repartitionByRange`, `randomSplit`, set ops, `withColumns*`, `withMetadata`, `colRegex`, cache/persist, `tail`/`offset`, catálogo, UDF/pandas UDF/UDTF Python, `applyInPandas`/`applyInArrow`/`mapInArrow`, `lateralJoin`, `tvf`, bucketBy/insertInto, text/xml/orc, argumentos de `sql()` nomeados e posicionais, VARIANT, intervalos, CHAR/VARCHAR.

## MLlib (Connect)

Rodada de 2026-12-25 (commits 1f2fcf0 e 8f2ccb2): 54 de 63 casos iguais ao Spark (sonda de 65 casos; diferenças de último bit em float aceitas).

Corrigido nesta rodada: GLR, Isotonic, AFT, árvores (`trees`), OneVsRest (`aggregate` com tipo comparado estruturalmente), fetch de relação ML (Word2Vec, ALS, PIC, PrefixSpan, FPGrowth, `Correlation`, `ChiSquareTest`, `KolmogorovSmirnovTest` com p-valor da commons-math), atributos de summary (`r2`, `areaUnderROC`, `areaUnderPR`), `Summarizer` (`aggregate_metrics`; `numNonzeros` falha como no Spark 4.3), `Imputer`, `RFormula`, `TargetEncoder`, `FPGrowth`, helpers `______ML_CONNECT_HELPER______` (StopWords, `handleOverwrite`, `countVectorizerModelFromVocabulary`), `PipelineModel.load`, colunas vetor/matriz devolvidas como `DenseVector`/`DenseMatrix` (schema com VectorUDT/MatrixUDT).

Depois (commits 5e88443 a 4876b1c): `ChiSqSelector`, `UnivariateFeatureSelector`, `VarianceThresholdSelector`, `RobustScaler`, `VectorIndexer`, `BucketedRandomProjectionLSH`, `MinHashLSH`, `SQLTransformer`, `Interaction`, `FeatureHasher`, `StringIndexer` multi-coluna, `fromLabels`, save/load de `FPGrowthModel` e regras como no Spark, relações de summary (`roc`, `pr`, `predictions`, by-threshold, `residuals`, `cluster`), `evaluate`, estatísticas da regressão linear (`pValues`, `tValues`, erros-padrão). Sonda de 65 casos: 63 iguais (resto: último bit de float).

LogisticRegression binária: L-BFGS do Breeze 2.1 portado do bytecode (busca de linha Wolfe forte, histórico m=10, convergência relativa), com padronização e centragem como o Spark; `objectiveHistory`/`totalIterations` e coeficientes com `maxIter` baixo iguais.

KMeans com seed: inicialização do Spark portada (`takeSample` com java.util.Random e amostragem Bernoulli/gap por partição com XORShiftRandom, passos k-means||, `LocalKMeans.kMeansPlusPlus`; `initMode=random`; `maxIter=0`). Sonda de 12 casos (k, seed, modo, 20/57/200 linhas): `clusterSizes`, `numIter`, `trainingCost` e centros iguais ao Spark. Nota: as partições seguem `defaultParallelism` (núcleos), como a relação local do Spark; o seed padrão do PySpark é um hash do Python por processo (não comparável).

## Streaming

- `applyInPandasWithState`: corrigido (estado `GroupState` por grupo entre micro-lotes, timeouts de processamento e evento, `remove`, opções de leitura de arquivo em streaming; em batch recusa com o texto do Spark).
- Igual ao Spark: triggers `availableNow`, `once`, `continuous`, `transformWithStateInPandas`, `socket`, `readStream.table`, `toTable`, listeners, `streams.active`.

## RDD

- `subtractByKey`: corrigido; usa o `portable_hash` como `cogroup`. Nota: o hash de string do Python mudou no 3.11 (SipHash-1-3), então o layout de chaves string depende da versão do Python do worker; o motor segue o oracle 3.10.

## Escala (resultado igual, execução diferente)

Sem mudança desde a revisão de 2026-12-22: estado de `session_window` e agregações não decomponíveis guarda linhas; Python (`mapInPandas`/RDD) em subprocessos do servidor; ML coleta no driver; GraphX só local; LATERAL correlacionado com limites configuráveis.

## Plugin JVM (fica para o fim)

`saveAsHadoop*`/`saveAsSequenceFile`/`hadoopFile`, `CREATE FUNCTION ... AS 'classe'`, `foreach`/`foreachBatch`/listeners Scala, `reflect`/`java_method` com classes arbitrárias, JDBC (precisa do driver Java), conversão YCCK/CMYK do ImageIO.
