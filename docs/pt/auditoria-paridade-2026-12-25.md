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
- `COLLATE` / collations: `expr COLLATE c`, `collate(expr, c)`, `CAST(x AS STRING COLLATE c)` e colunas `STRING COLLATE c` em `CREATE TABLE` (DESCRIBE, SHOW CREATE TABLE, filtros); comparação, `IN`, `BETWEEN`, `LIKE/ILIKE`, `ORDER BY`, `GROUP BY`/`DISTINCT`, `min/max`, `count(DISTINCT)` e funções de texto (`contains`, `startswith`, `instr`, `locate`, `replace`, `split`, `substring_index`, `translate`, `array_contains`...) sob UTF8_LCASE, UNICODE, locais ICU com `_CI/_AI/_RTRIM`; nomes de saída do Spark (`'A' collate UTF8_LCASE`); `typeof`/`collation()`; `COLLATION_INVALID_NAME` com as sugestões do Spark e `COLLATION_MISMATCH.EXPLICIT/IMPLICIT`; `collations()` com colunas em maiúsculas. Notas: a chave UNICODE/locale é aproximada (minúscula + sem acento + desempate por caixa), não a ordenação ICU completa; `collate()` sobre não-string não dá `DATATYPE_MISMATCH`; a colação de coluna é resolvida pelo nome da coluna nas tabelas citadas.
- `TRANSFORM ... ROW FORMAT DELIMITED` na entrada e na saída: `FIELDS TERMINATED BY` (saída dividida como `String.split` do Java, regex), `NULL DEFINED AS`, `LINES TERMINATED BY '\n'`, padrão `\u0001` no lado sem formato, valores complexos em JSON (`[1,2]`, `{"k":1}`), saída tipada com NULL quando não converte; `ROW FORMAT SERDE` dá `UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE` e outro `LINES` dá `INVALID_SQL_SYNTAX.UNSUPPORTED_ROW_FORMAT_LINES_TERMINATED_BY`.
- Nomes com caixa definidos na própria consulta (``SELECT name FROM (SELECT 1 AS `Name`)``, ``AS t(`X`)``) e colunas de `collations()` resolvem sem caixa; coluna qualificada (`t.NAME`) sai com o nome digitado. Nota: campo de struct (`s.b` para o campo `B`) ainda exige a caixa exata.
- `SET -v`: as 345 confs públicas do Spark 4.3.0 (chave, valor atual, descrição, versão), com o valor definido na sessão; `SET k=v` de confs sem efeito no motor (`spark.sql.shuffle.partitions`, `autoBroadcastJoinThreshold`, ...) agora é lido de volta por `SET k`/`conf.get`.

Ainda abertos:

| Caso | spark-rust hoje |
| --- | --- |
| `SET` sem argumento e `conf.getAll` | o Spark lista as confs da JVM (`spark.app.id`, `spark.driver.*`, ...) e as definidas; nós listamos 4 chaves do motor. Depende do ambiente. |

## SQL: o Spark recusa e o spark-rust aceita, ou classe de erro diferente

Fechados: `writeTo` em tabela de arquivo do catálogo de sessão (V1): `replace`/`createOrReplace` dão `REPLACE TABLE AS SELECT` não suportado e `append`/`overwrite`/`overwritePartitions` dão `Cannot write into v1 table`, como o 4.3; `dropDuplicatesWithinWatermark` em batch (`_LEGACY_ERROR_TEMP_3102`) e `TIME` desligado como `AnalysisException`; `UPDATE`/`DELETE`/`MERGE`/`INSERT ... REPLACE WHERE` (`UNSUPPORTED_FEATURE.TABLE_OPERATION`, com a classe Java de cada um), `VERSION|TIMESTAMP AS OF` (`UNSUPPORTED_FEATURE.TIME_TRAVEL`), `CALL` (`UNRESOLVED_ROUTINE`), `SHOW PROCEDURES` (`MISSING_CATALOG_ABILITY.PROCEDURES`), `STORED AS`/`ROW FORMAT` (`NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT`, sem o plano que o Spark anexa), coluna `GENERATED ALWAYS AS` em parquet, `= ANY (subquery)`, `UNION BY NAME`, `TABLESAMPLE` sobre função de tabela (`PARSE_SYNTAX_ERROR` na mesma posição).

Ainda abertos:

- `reflect`/`java_method`/`try_reflect` com classes Java (`Math.abs`, `String.valueOf`): sem JVM falham (ou `try_reflect` dá NULL).
- Erros de análise: o Spark anexa o plano lógico (`'Project ...`) ao texto; nós não.

## DataFrame / Connect

- `mapInPandas(..., barrier=True)` (e `mapInArrow`): recusado ("barrier execution is not supported by the local Rust scheduler").
- Corrigidos: `groupBy().cogroup().applyInPandas` e `mapInPandas` com pandas 3 (colunas `str` em pyarrow: lote montado por `combine_chunks`); `spark.sql("... {d}", d=df)`.
- Tipo `GEOMETRY`: `st_geomfromwkb` devolve BINARY; Spark devolve `GeometryType(0)`.
- Escrita Avro (`format("avro").save`) e tabela `iceberg` por `writeTo`: recusadas pelo escritor nativo.
- `explain` (todos os modos): texto do plano do DataFusion, não do Catalyst.

Igual ao Spark nesta rodada: describe/summary, stat (`corr`, `cov`, `crosstab`, `freqItems`, `approxQuantile`, `sampleBy`), na, pivot, cube/rollup, janelas, `repartitionByRange`, `randomSplit`, set ops, `withColumns*`, `withMetadata`, `colRegex`, cache/persist, `tail`/`offset`, catálogo, UDF/pandas UDF/UDTF Python, `applyInPandas`/`applyInArrow`/`mapInArrow`, `lateralJoin`, `tvf`, bucketBy/insertInto, text/xml/orc, argumentos de `sql()` nomeados e posicionais, VARIANT, intervalos, CHAR/VARCHAR.

## MLlib (Connect)

33 de 65 casos divergem. Recusado ("not supported by the native engine yet"):

- Estimadores: `GeneralizedLinearRegression`, `IsotonicRegression`, `AFTSurvivalRegression`, `ChiSqSelector`, `UnivariateFeatureSelector`, `VarianceThresholdSelector`, `RobustScaler`, `VectorIndexer`, `BucketedRandomProjectionLSH`, `MinHashLSH`.
- Transformadores: `SQLTransformer`, `Interaction`, `FeatureHasher`.
- Modelos de árvore (`RandomForest*`, `GBT*`): fit falha no fetch de `trees`.
- `OneVsRest`: função `array_binary_search` não registrada.
- Fetch de relação ML (Word2Vec `getVectors`, ALS `recommendForAllUsers`, PIC, PrefixSpan, `Correlation`, `ChiSquareTest`, `KolmogorovSmirnovTest`).
- Atributos de modelo/summary: `LDA.vocabSize`, `summary.areaUnderROC`, `summary.r2` etc.
- `Summarizer`: função `aggregate_metrics` não registrada.
- `Imputer`, `RFormula`, `TargetEncoder`, `FPGrowth`: procuram a coluna `features` que não existe no DataFrame.
- `StopWordsRemover`/`NGram` e `PipelineModel.load`: objeto `______ML_CONNECT_HELPER______` desconhecido.
- `ClusteringEvaluator`: corrigido (silhouette do `engine-ml`, com `weightCol` e `distanceMeasure`; 0,7743104145 como o Spark).
- Save/load de `LogisticRegressionModel`: `coefficients` volta como string JSON, não `DenseVector`.

Igual ao Spark: LogisticRegression, DecisionTree, LinearSVC, NaiveBayes, MLP, FM, LinearRegression, KMeans, BisectingKMeans, GaussianMixture, pipeline TF-IDF, StandardScaler, MinMax, MaxAbs, PCA, Normalizer, PolynomialExpansion, ElementwiseProduct, DCT, VectorSlicer, StringIndexer+OneHotEncoder, Bucketizer, QuantileDiscretizer, RegexTokenizer, CrossValidator, TrainValidationSplit, avaliadores binário e de regressão.

## Streaming

- `applyInPandasWithState`: corrigido (estado `GroupState` por grupo entre micro-lotes, timeouts de processamento e evento, `remove`, opções de leitura de arquivo em streaming; em batch recusa com o texto do Spark).
- Igual ao Spark: triggers `availableNow`, `once`, `continuous`, `transformWithStateInPandas`, `socket`, `readStream.table`, `toTable`, listeners, `streams.active`.

## RDD

- `subtractByKey`: corrigido; usa o `portable_hash` como `cogroup`. Nota: o hash de string do Python mudou no 3.11 (SipHash-1-3), então o layout de chaves string depende da versão do Python do worker; o motor segue o oracle 3.10.

## Escala (resultado igual, execução diferente)

Sem mudança desde a revisão de 2026-12-22: estado de `session_window` e agregações não decomponíveis guarda linhas; Python (`mapInPandas`/RDD) em subprocessos do servidor; ML coleta no driver; GraphX só local; LATERAL correlacionado com limites configuráveis.

## Plugin JVM (fica para o fim)

`saveAsHadoop*`/`saveAsSequenceFile`/`hadoopFile`, `CREATE FUNCTION ... AS 'classe'`, `foreach`/`foreachBatch`/listeners Scala, `reflect`/`java_method` com classes arbitrárias, JDBC (precisa do driver Java), conversão YCCK/CMYK do ImageIO.
