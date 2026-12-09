# Spark 4.3.0 function inventory

Generated from Apache Spark's version-pinned SQL built-in and PySpark functions reference pages. These rows inventory the Spark surface; they do not claim every entry works. Only behavior exercised by repository tests is called tested, and those tests are not a complete Spark differential suite. `datafusion_default_registered_no_spark_parity_evidence` and `datafusion_spark_provider_registered_no_spark_parity_evidence` mean a provider is registered but has no evidence of Spark parity. `native_implementation_registered_no_spark_parity_evidence` and `native_alias_registered_no_spark_parity_evidence` mean Rust code or an alias exists without tested Spark behavior. `python_api_wrapper_only` means only a PySpark API entry is identified, not native Connect execution. None count as ready. Partial statuses mean a known implementation has known gaps; `coverage_audit_required` means implementation and behavior have not yet been established.

The provider inventory includes 99 custom providers from `datafusion-spark` 56.0.0 and 226 exact function names from DataFusion 56's default scalar, nested/higher-order, and aggregate registration vectors. Fifteen names occur in both sets, giving 310 unique names across 325 source records. `NativeSession` calls `with_default_features()` followed by `with_spark_features()`; the latter may override same-name defaults. These provider counts are audit inputs only; registration is not counted as Spark support.

- `datafusion-spark 56.0.0: 99 custom function providers registered; runtime semantics still require audit`
- `spark_sql_builtin: 573 entries, 24 categories` (refreshed from the pinned Spark docs)
- Current SQL status: 172 implementations await behavior audit, 36 have documented partial behavior, 96 generic DataFusion providers, 70 `datafusion-spark` providers, 12 native implementations, and 1 alias have no Spark parity evidence; 175 require coverage audit; only 9 implementations and 2 aliases have focused behavior tests. No count here claims full Spark differential parity.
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
- Current status: 157 Connect entries remain behavior-unverified; 12 have
  documented partial behavior, 90 are Python API wrapper entries without
  Connect proof, 20 implementations and 1 alias have focused Connect behavior
  tests, and 288 still require coverage audit. `collect_list` and
  `collect_set` now have partial native Rust aggregate implementations; the
  timestamp epoch constructors have focused SQL tests.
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
`engine-rdd`. O estado `implemented_local_native_semantics_pending` confirma
somente que existe um método Rust correspondente; compatibilidade de assinatura,
erros e comportamento ainda exige auditoria diferencial. Métodos `partial` têm
limitações descritas na própria linha. Os ausentes foram separados entre lacunas
de API nativa e recursos de scheduler, checkpoint, Hadoop ou worker Python. No
inventário atual, 69 métodos estão catalogados como implementação local com
auditoria semântica pendente, 30 são parciais e 7 dependem de suporte ausente.
`checkpoint()` agora usa um diretório configurável
via `set_checkpoint_dir`, materializa um formato interno Rust e corta a linhagem;
serialização intercambiável com Spark e materialização lazy ainda faltam.
`barrier().mapPartitions` tem sincronização e
`allGather` local entre partições; coordenação distribuída entre workers ainda
falta. `saveAsSequenceFile` escreve SequenceFile V6 sem compressão no filesystem
local para tipos Rust que implementem `HadoopWritable`. `saveAsPickleFile` grava
SequenceFile V6 com valores Pickle protocol 3 em lotes Java-serializados sem
JVM; exige `Serialize` e não reproduz bytes do CPython nem tipos Python
arbitrários. Codecs de compressão, filesystems Hadoop e `OutputFormat`
arbitrários continuam fora do suporte nativo.

Fonte: <https://spark.apache.org/docs/4.3.0/api/python/reference/api/pyspark.RDD.html>

## API DataFrame do PySpark

[`pyspark_dataframe_api.csv`](pyspark_dataframe_api.csv) cataloga 212 assinaturas
em 11 classes, incluindo `DataFrame`, `GroupedData`, `DataFrameReader/Writer`,
`DataStreamReader/Writer`, `TableArg` e operações cogrouped. Os links apontam
para as referências oficiais Spark 4.3.0; `rust_evidence` identifica o caminho
Rust observado sem afirmar paridade. Há 69 entradas Connect pendentes de
comparação semântica; 74 parciais em quatro estados do catálogo; 24 sem suporte
nativo/worker observado; 29 pendentes do motor de streaming; e 9 que aguardam
auditoria de cobertura. `mapInArrow`, `mapInPandas` e `GroupedData.applyInPandas`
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

[`spark_ml_graph_api.csv`](spark_ml_graph_api.csv) cataloga 143 recursos de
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
persistência ou integração Arrow. O inventário tem 143 recursos: 91 linhas
`partial_native_rust` e 52 linhas `missing_native_rust`, incluindo as entradas
Estimator/Model de MaxAbsScaler, MinMaxScaler e StandardScaler como núcleos locais parciais.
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

O CSV de ML foi reconstruído a partir das referências Spark 4.3.0 e das evidências
do workspace depois de uma gravação interrompida. A contagem e a unicidade das
143 linhas foram verificadas; as notas de cada linha ainda precisam de revisão
contra uma cópia anterior, que não estava disponível.

Fontes: <https://spark.apache.org/docs/4.3.0/ml-guide.html> e
<https://spark.apache.org/docs/4.3.0/graphx-programming-guide.html>

`mask()` foi implementada no motor SQL Rust e fica disponível para chamadas SQL/Connect. Aceita texto e até quatro substituições constantes; as categorias Lu, Ll e Nd do Unicode escolhem maiúsculas, minúsculas e dígitos. Substituições `NULL` preservam a categoria correspondente. A tabela Unicode da crate Rust pode diferir da versão usada por `java.lang.Character` no JDK do Spark.

`startswith()` e `endswith()` estão registradas como funções nativas: comparação literal sensível a maiúsculas sobre strings ou binários, duas entradas e propagação de `NULL`.

`substring_index(str, delim, count)` foi adicionada ao SQL/Connect Rust. Busca delimitador literal sensível a maiúsculas, conta da esquerda para valores positivos e da direita para negativos; contagem zero ou delimitador vazio retorna string vazia; se faltarem ocorrências, preserva a entrada.

`contains(left, right)` procura uma sequência literal de bytes em strings UTF-8 ou binárias e propaga `NULL`, conforme a função Spark 4.3.0.

`instr(str, substr[, start[, occurrence]])` agora cobre ocorrências sobrepostas, busca reversa, índice por ponto de código e as regras de start/NULL. Continua parcial porque o Spark também respeita collations ICU e case-insensitive, ainda sem suporte aqui.

`contains`, `startswith`, `endswith` e `substring_index` ficam como parciais: implementam busca binária sensível a maiúsculas, mas ainda não reproduzem collations explícitas de Spark como ICU ou case-insensitive.

`position(substr, str[, pos])` e `locate(substr, str[, pos])` agora usam busca Rust por pontos de código; início abaixo de 1 e início nulo retornam zero, como no Spark. Mantêm status parcial pela falta de collations explícitas.

O núcleo `QuantileDiscretizer` local em Rust usa quantis empíricos exatos de uma coluna em memória. O Spark 4.3.0 usa sumários distribuídos Greenwald-Khanna; `relativeError` limita o erro de rank e, por isso, valores de split podem divergir localmente dentro dessa faixa. Nulos e NaN não participam do ajuste; `handleInvalid` é aplicado no transform do modelo.
