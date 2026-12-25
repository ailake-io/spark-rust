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

| Caso | spark-rust hoje |
| --- | --- |
| `DECLARE VARIABLE`, `SET VAR`, uso de variável de sessão | erro de sintaxe |
| `EXECUTE IMMEDIATE '...' USING ...` | "USING is not supported" |
| SQL scripting (`BEGIN ... DECLARE ... WHILE ... END`) | erro de sintaxe |
| `CREATE [TEMPORARY] FUNCTION f(x INT) RETURNS INT RETURN ...` (UDF SQL escalar) e `RETURNS TABLE(...)` (UDTF SQL) | erro de sintaxe |
| `IDENTIFIER('t')` em FROM, select, CREATE/DROP | função de tabela não encontrada / sintaxe |
| `UNPIVOT` em SQL (com `INCLUDE NULLS`) | nó AST não suportado |
| `ORDER BY ALL` (também com `GROUP BY ALL`) | `UNRESOLVED_COLUMN` |
| `CLUSTER BY`, `DISTRIBUTE BY ... SORT BY` em SELECT | "not implemented" |
| `COLLATE` / collations (`utf8_lcase`, `unicode_ci`, `collation()`) | nó AST não suportado |
| Caminho de VARIANT `v:a.b[1]` (e `::tipo` depois) | operador `Colon` não suportado |
| `NATURAL JOIN` | nome de campo duplicado |
| `SELECT explode(...) AS (x)` (alias entre parênteses) | "multiple aliases" |
| `TRANSFORM(...) USING 'script'` | erro de sintaxe |
| `INSERT INTO t BY NAME ...` | erro de sintaxe |
| `INSERT OVERWRITE DIRECTORY ... USING fmt` | erro de sintaxe |
| `ADD JAR`/`ADD FILE`/`LIST FILES`/`LIST JARS`, `SET -v` | erro de sintaxe |
| `SHOW CURRENT NAMESPACE` | erro de planejamento |
| `CREATE VIEW ... WITH SCHEMA EVOLUTION` | erro de sintaxe |
| `CREATE TABLE ... CLUSTER BY (col)` | erro de sintaxe |
| `ANALYZE TABLE ... FOR ALL COLUMNS` e estatísticas de coluna em `DESCRIBE EXTENDED t col` | estatísticas ficam NULL |
| `LIKE ANY (...)` sobre coluna INT | sem coerção para STRING |
| `SET` sem argumento | lista só 4 chaves; `conf.getAll` idem |

## SQL: o Spark recusa e o spark-rust aceita, ou classe de erro diferente

- `UPDATE`/`DELETE`/`MERGE` em tabela parquet: Spark `UNSUPPORTED_FEATURE.TABLE_OPERATION`; nosso texto é outro.
- `INSERT ... REPLACE WHERE`, `VERSION AS OF`, `CALL`, `SHOW PROCEDURES`, Hive `STORED AS`/`ROW FORMAT`: Spark dá classe própria (`UNSUPPORTED_FEATURE.*`, `MISSING_CATALOG_ABILITY.PROCEDURES`, `NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT`, `UNRESOLVED_ROUTINE`); nós, sintaxe ou "not implemented".
- Coluna `GENERATED ALWAYS AS` em parquet: Spark recusa; nós criamos.
- `writeTo(t).createOrReplace()` em tabela do catálogo de sessão: Spark recusa (`REPLACE TABLE AS SELECT`); nós gravamos.
- `= ANY (subquery)`, `UNION BY NAME`, `TABLESAMPLE (n ROWS)`/`(BUCKET x OUT OF y)` sobre `range()`: Spark dá erro de sintaxe; nós executamos.
- `:p` sem valor: Spark `UNBOUND_SQL_PARAMETER`; nós erro de execução.
- Tipo de exceção: `dropDuplicatesWithinWatermark` em batch e `TIME` desligado saem como `SparkException`/`SparkRuntimeException` em vez de `AnalysisException` (mesmo texto).
- `reflect`/`java_method`/`try_reflect` com classes Java (`Math.abs`, `String.valueOf`): sem JVM falham (ou `try_reflect` dá NULL).

## DataFrame / Connect

- `mapInPandas(..., barrier=True)` (e `mapInArrow`): recusado ("barrier execution is not supported by the local Rust scheduler").
- `groupBy().cogroup().applyInPandas`: falha no worker (`Cannot convert pyarrow.lib.ChunkedArray to pyarrow.lib.Array`).
- `spark.sql("... {d}", d=df)` (DataFrame como argumento): `TABLE_OR_VIEW_NOT_FOUND` da view temporária do cliente.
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
- `ClusteringEvaluator` (silhouette) dá 34,17 contra 0,774 do Spark: **resultado errado**.
- Save/load de `LogisticRegressionModel`: `coefficients` volta como string JSON, não `DenseVector`.

Igual ao Spark: LogisticRegression, DecisionTree, LinearSVC, NaiveBayes, MLP, FM, LinearRegression, KMeans, BisectingKMeans, GaussianMixture, pipeline TF-IDF, StandardScaler, MinMax, MaxAbs, PCA, Normalizer, PolynomialExpansion, ElementwiseProduct, DCT, VectorSlicer, StringIndexer+OneHotEncoder, Bucketizer, QuantileDiscretizer, RegexTokenizer, CrossValidator, TrainValidationSplit, avaliadores binário e de regressão.

## Streaming

- `applyInPandasWithState`: falha ("streaming input has no supported streaming source") com fonte `rate`.
- Igual ao Spark: triggers `availableNow`, `once`, `continuous`, `transformWithStateInPandas`, `socket`, `readStream.table`, `toTable`, listeners, `streams.active`.

## RDD

- `subtractByKey`: ainda usa o `HashPartitioner` JVM; para chave string ou `-1` o layout das partições diverge do `portable_hash` do PySpark (oracle em `RddPairJoinSubtractHashReference.py`). A tabela de [revisao-paridade-2026-12-22.md](revisao-paridade-2026-12-22.md) dizia "sem diferença conhecida"; estava errada.

## Escala (resultado igual, execução diferente)

Sem mudança desde a revisão de 2026-12-22: estado de `session_window` e agregações não decomponíveis guarda linhas; Python (`mapInPandas`/RDD) em subprocessos do servidor; ML coleta no driver; GraphX só local; LATERAL correlacionado com limites configuráveis.

## Plugin JVM (fica para o fim)

`saveAsHadoop*`/`saveAsSequenceFile`/`hadoopFile`, `CREATE FUNCTION ... AS 'classe'`, `foreach`/`foreachBatch`/listeners Scala, `reflect`/`java_method` com classes arbitrárias, JDBC (precisa do driver Java), conversão YCCK/CMYK do ImageIO.
