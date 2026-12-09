# Alvo de compatibilidade: Apache Spark 4.3.0

O projeto usa Spark 4.3.0 como alvo fixo de paridade. O catálogo em
[`compat/spark-4.3.0`](../compat/spark-4.3.0/SOURCES.md) foi extraído das
referências oficiais versionadas: contém 574 assinaturas distintas de funções
SQL integradas em 24 categorias e 568 entradas da API
`pyspark.sql.functions` em 28 categorias.
O escopo também está inventariado em [212 assinaturas da API PySpark DataFrame](../compat/spark-4.3.0/pyspark_dataframe_api.csv)
e [141 recursos de MLlib/GraphX](../compat/spark-4.3.0/spark_ml_graph_api.csv);
esses catálogos distinguem APIs cliente, workers Python, streaming e algoritmos
que podem ser portados para Rust.

As planilhas são inventários, não declarações de suporte. Cada linha exige uma
auditoria de registro, tipos aceitos, nulidade, erros, timezone, precisão,
ordenação e comportamento ANSI contra o Spark 4.3.0. A existência de um nome no
DataFusion, por si só, não prova semântica igual à do Spark.

## Classificação de runtime

| Superfície | Onde executar neste projeto | Observação |
| --- | --- | --- |
| Funções SQL integradas, agregações, janelas, geradores e table functions | Motor Rust | Não precisam de JVM; devem ser portadas ou validadas no executor Rust. |
| `pyspark.sql.functions` que constroem expressões/planos | Cliente Python/Connect + motor Rust | São chamadas de API e podem virar plano/protobuf sem executar Java. |
| UDF/UDTF Python e Pandas/Arrow UDF | Worker Python opcional, sem JVM | Código Python exige runtime Python, mas não Java; transporte por Arrow. |
| UDF/UDTF Java/Scala e conectores que só existem em JAR | Sidecar JVM, fora do motor Rust | Usar somente quando a execução realmente exigir bytecode/JAR legado. |
| RDD nativo do projeto | Motor Rust | Linhagem, transformações e shuffle devem ser implementados nativamente. |
| RDD baseado em closures/JARs Java ou Scala | Sidecar JVM isolado | Não incorporar JVM ao processo Rust. RDD Python pode usar workers Python. |

As funções PySpark podem construir planos para Spark Connect sem exigir uma
JVM no cliente; a paridade da implementação ainda deve ser auditada função por
função.

UDF escalar Python no Connect mantém o caminho `SQL_BATCHED_UDF` (eval type 100)
e também aceita `SQL_ARROW_BATCHED_UDF` (101): o executor envia batches Arrow IPC
a um worker CPython e chama a função uma vez por linha, produzindo a saída no
tipo Arrow declarado. O caminho 101 cobre tipos primitivos boolean, numéricos,
decimal, date, binary, string e timestamp UTC/NTZ, além de listas, structs e
mapas com chaves escalares simples. Cada sub-batch é limitado a 10.000 linhas e
64 MiB; schemas aninhados limitam profundidade a 64 e cada container a um milhão
de itens. Ele requer `pyarrow` no interpretador configurado em
`SPARK_RUST_PYTHON_EXECUTABLE` e retorna erro explícito quando o pacote falta.
Pandas UDFs e mapas com chaves complexas não são implementados por esse caminho.

`DataFrame.isEmpty()` não usa uma resposta booleana especial no Connect 4.3.0:
o cliente PySpark constrói `select().take(1)`, que envia um Project vazio e
`Limit(1)` e recebe o `ArrowBatch` normal; o cliente retorna se recebeu zero
linhas. O handler Rust já traduz Project e Limit para DataFusion, e a projeção
vazia preserva a contagem de linhas. Assim a ação só solicita até uma linha sem
adicionar um RPC específico. Veja a [implementação do cliente Connect Spark
4.3.0](https://github.com/apache/spark/blob/v4.3.0/python/pyspark/sql/connect/dataframe.py).

`DataFrameReader.text(..., wholetext=True)` chega ao Connect como opção de
DataSource `wholetext` (lowercase). O executor local preserva a separação padrão
por LF/CRLF/CR quando falso; quando verdadeiro, emite um `value: STRING` com o
conteúdo UTF-8 integral de cada arquivo, sem retirar terminadores, inclusive
uma linha vazia para arquivo vazio. Diretórios percorrem arquivos visíveis
recursivamente e múltiplos caminhos são unidos. Para manter o modo local
limitado, wholetext aceita até 10.000 arquivos, 64 MiB por arquivo e 256 MiB no
total; globs, `lineSep`, schemas explícitos e opções adicionais continuam fora
do suporte.

`DataFrame.cache`/`persist` materializa a relação localmente sob demanda,
consumindo os streams Arrow em incrementos. Cada materialização é limitada a
1.000.000 linhas, 100.000 batches e 128 MiB de arrays Arrow; o batch que excede
o limite é rejeitado antes de ser retido no cache. Checkpoints confiáveis locais
usam os mesmos limites e gravam cada batch diretamente no arquivo IPC, sem
manter o conjunto em memória.

`DataFrame.fillna` tem teste Connect focal para preencher NULL em INT a partir
de literal LONG, substituir NaN em DOUBLE e deixar uma coluna não selecionada
intacta. Resolução de subsets, demais tipos/coerções e diagnósticos ainda não
foram validados diferencialmente.

`DataFrame.sampleBy` executa a relação Connect `StatSampleBy` localmente. Como
no Spark 4.3, cada linha recebe um `rand(seed)` e é mantida quando o valor é
menor que a fração de seu estrato; estratos não presentes no mapa, incluindo
NULL quando não estiver explicitamente mapeado, usam fração zero.
O executor usa XORShift com `seed + índice da partição local`. Sem seed
explícita, gera um seed aleatório por execução. O processamento consome os
streams incrementalmente e limita a entrada a 1.000.000 linhas, 100.000 batches
e 128 MiB de arrays Arrow; os batches selecionados retidos também têm limite de
128 MiB. O resultado é uma amostra sem reposição. A amostra reproduzível é
estável para a mesma ordem e particionamento locais, mas não garante os mesmos
registros de um cluster Spark com outro layout de partições. As chaves do mapa
de frações aceitam literais primitivos; chaves estruturadas (struct, array ou
map) ainda não são suportadas. Referências:
[DataFrameStatFunctions.sampleBy no Spark 4.3.0](https://github.com/apache/spark/blob/v4.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrameStatFunctions.scala)
e [Rand](https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/randomExpressions.scala).

`DataFrame.toJSON()` agora traduz `to_json(struct(*))` no Connect: o Project expande a estrela aninhada para as colunas de entrada e chama o provider SQL Rust. O helper `ConnectSession::execute_plan_json_partitions` continua oferecendo JSON local por partição, com limites de linhas/batches/bytes. O provider suporta estruturas, listas, mapas com chaves string, `ignoreNullFields`, ordenação recursiva com `sortKeys`, escapes `writeNonAsciiCharacterAsCodePoint` e pretty output; formatos de timezone/locale e valores variant continuam parciais. Veja [dataframe_tojson.md](dataframe_tojson.md).

`explode(array_col)`, `explode_outer(array_col)`, `posexplode(array_col)` e `posexplode_outer(array_col)` usam Unnest nativo para uma coluna array direta. Connect aceita uma expressão geradora por projeção; SQL local reescreve funções diretas da lista SELECT. `posexplode` retorna posição INT zero-based e valor. O modo comum remove arrays nulos/vazios, e o modo outer produz uma linha com saída null nesses casos. Mapas, `inline`, `stack`, expressões compostas e múltiplos geradores em uma projeção Connect ainda não estão cobertos. Veja [connect_explode.md](connect_explode.md).

`array_contains(array, value)` foi substituído por uma UDF Rust para respeitar a propagação de `NULL` do Spark quando não há correspondência e o array contém algum item nulo. O provider atende SQL local e Connect para arrays Arrow List/LargeList/FixedSizeList, com limites locais de linhas, bytes e elementos varridos; coerções e igualdade de tipos aninhados ainda precisam de comparação diferencial. Veja [array_contains-native.md](array_contains-native.md).

`array_size(array)` tem testes SQL local e Connect para saída INT, array comum/vazio, elementos NULL e entrada NULL. Esses testes validam apenas os resultados cobertos; outros tipos, diagnósticos e paridade diferencial ainda precisam de auditoria.

`array_join(array, delimiter[, nullReplacement])` tem cobertura focal em SQL local e Spark Connect para ignorar NULLs sem substituto, aplicar o texto de substituição e propagar NULL em array, delimiter ou substituto explicitamente nulo. Coerção de tipos, collation e metadados CHAR/VARCHAR ainda estão sob auditoria.

`array_compact(array)` usa uma UDF Rust que remove somente elementos NULL do nível externo, mantendo array NULL e valores nulos em arrays internos. Testes SQL e Connect cobrem esses casos; a UDF aceita Arrow List/LargeList e tem limite local de 8 milhões de elementos de saída. Outros tipos Arrow, coerção e diagnósticos permanecem pendentes.

`arrays_overlap(a1, a2)` compara elementos após coerção para um tipo comum e preserva a regra ternária de NULL do Spark: sem interseção, listas não vazias com elemento NULL resultam em NULL; lista vazia resulta em `false`. Testes SQL e Connect incluem NaN e coerção INT/BIGINT. Tipos aninhados/collation e diagnósticos exatos permanecem parciais.

`array_append` e `array_prepend` têm testes SQL e Connect para ordem, NULLs existentes, elemento NULL e array NULL. Os caminhos usam o provider nested padrão do DataFusion; coerção de tipos, arrays aninhados e diagnósticos ainda não foram comparados de forma diferencial.

`array_distinct` tem testes SQL e Connect para manter a primeira ocorrência, remover duplicatas, reter um NULL e propagar array NULL. Igualdade para NaN/tipos complexos, coerções e diagnósticos continuam em auditoria.

`array_min` e `array_max` usam UDFs Rust próprias. Testes SQL e Connect verificam seleção min/max em INT e STRING, NULLs internos/externos, arrays vazios e a ordenação de NaN prevista pelo Spark. Ordenação de tipos aninhados, coerções e diagnósticos permanecem parciais.

`array_union` tem testes SQL e Connect para a ordem da primeira ocorrência ao combinar os arrays, remoção de duplicatas/NULLs repetidos e propagação de array NULL. O DataFusion nested provider ainda requer validação de coerção, igualdade de NaN/estruturas e diagnósticos.

`array_intersect` e `array_except` têm testes SQL e Connect que verificam a ordem baseada no primeiro array, remoção de duplicatas, tratamento de elementos NULL e propagação de array NULL. Coerção, igualdade para NaN/valores complexos e diagnósticos do provider nested ainda não foram validados por completo.

`sort_array` tem testes SQL e Connect para ordem ascendente e descendente, NULLs no início/fim, NaN e array NULL. A ordenação de tipos complexos, coerções e diagnósticos continuam parciais. O Spark documenta essa ordem de NULLs e NaN na [referência da função para 4.3](https://spark.apache.org/docs/4.3.0/api/sql/array-functions/).

`DataFrame.observe` usa `CollectMetrics` no Spark Connect. O executor Rust
preserva as linhas da relação e envia agregações escalares com alias em
`ExecutePlanResponse.observed_metrics`. O caminho local aceita até 256
expressões, 1 milhão de linhas e 64 MiB de arrays Arrow por observação; relações
`CollectMetrics` aninhadas e métricas que retornam mapas ainda não são cobertas.

`DataFrame.repartitionByRange` é executado localmente quando o Connect envia
expressões `SortOrder`: o motor ordena por essas chaves, escolhe cortes
quantílicos e move cada corte para depois das chaves empatadas. O resultado é
determinístico e limitado a 4.096 partições, 1 milhão de linhas, 128 MiB de
arrays Arrow e 1 milhão de batches. O Spark usa limites aproximados e a
distribuição depende do scheduler; formas hash e `repartitionById` agora
retornam erro explícito porque não têm executor local.

RDD nativo permanece uma responsabilidade do motor Rust. O sidecar só recebe
RDDs cuja execução dependa de closures, bytecode ou bibliotecas Java/Scala; os
workers Python são um runtime separado e sem JVM.

`DataFrame.writeTo` envia `WriteOperationV2`. O executor Rust aceita caminhos
absolutos (incluindo `file://`) com provedores parquet, csv, json, text e orc,
e também identificadores ASCII simples sem qualificador para tabelas temporárias
em memória da `NativeSession`. Em caminhos, `create` falha se o destino existir,
`append` acrescenta, e `overwrite`/`createOrReplace` substituem. Tabelas em
memória aceitam `create`, `createOrReplace`, `overwrite` completo e `append` com
schema Arrow exatamente igual; `create` falha quando a tabela já existe e
`overwrite`/`append` exigem tabela existente. Esses dados são voláteis, limitados
a uma sessão e não implementam catálogo durável; gravações ficam limitadas a
1 milhão de linhas, 128 MiB de arrays Arrow e 1 milhão de batches. `partitionedBy` aceita somente
referências simples a colunas no caminho de arquivos. Nomes qualificados,
provedor/opções/propriedades/particionamento em tabelas em memória, URIs remotas,
clustering, evolução de schema, overwrite condicional/por partição e `replace`
retornam erro explícito.

## Estado inicial do backend

O workspace habilita os recursos padrão do DataFusion e `datafusion-spark`,
selecionando também o dialeto Spark do parser. Os recursos padrão DataFusion
56.0.0 registram 226 nomes exatos de funções escalares, nested, higher-order e
agregadas; `datafusion-spark` 56.0.0 registra 99 provedores customizados. O
inventário conjunto está em
[`datafusion-spark-56.0.0-providers.csv`](../compat/spark-4.3.0/datafusion-spark-56.0.0-providers.csv).
Os 325 registros contêm 310 nomes únicos, pois 15 nomes aparecem nos dois
conjuntos. Um nome exato prova apenas que o builder registra um provedor; não
prova paridade de tipo, nulidade, erro ou comportamento. Planners de expressões,
operadores e funções herdadas ainda exigem auditoria separada.

O inventário também inclui funções recentes de variant, geoespacial, vetores e
sketches. Essas áreas precisam de auditoria própria e implementação nativa
quando o backend não fornecer semântica compatível. Só `*_behavior_tested`
significa que há testes locais do comportamento descrito; isso ainda não garante
paridade diferencial completa com Apache Spark. `datafusion_default_registered_no_spark_parity_evidence`
e `datafusion_spark_provider_registered_no_spark_parity_evidence` significam
explicitamente que existe um provider registrado, sem evidência de paridade
Spark. `native_implementation_registered_no_spark_parity_evidence` e
`native_alias_registered_no_spark_parity_evidence` indicam implementação ou
alias sem comportamento validado contra Spark. A presença de handler Connect,
wrapper Python ou nome no builder também não basta: apenas testes locais do
comportamento descrito contam como evidência focal, e não como paridade total.
Esses status não são contados como recursos prontos.

## Atualizar o inventário

`python3 tools/sync_spark_function_catalog.py` baixa apenas as páginas oficiais
da versão fixada e recria os CSVs. Ao atualizar o alvo, altere `VERSION` no
script, gere os arquivos e revise as diferenças junto com as notas de versão do
Spark.
