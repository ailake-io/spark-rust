# Alvo de compatibilidade: Apache Spark 4.3.0

O projeto usa Spark 4.3.0 como alvo fixo de paridade. O catálogo em
[`compat/spark-4.3.0`](../compat/spark-4.3.0/SOURCES.md) foi extraído das
referências oficiais versionadas: contém 573 assinaturas de funções SQL integradas
SQL integradas em 24 categorias e 568 entradas da API
`pyspark.sql.functions` em 28 categorias.
O escopo também está inventariado em [212 assinaturas da API PySpark DataFrame](../compat/spark-4.3.0/pyspark_dataframe_api.csv)
e [163 recursos de MLlib/GraphX](../compat/spark-4.3.0/spark_ml_graph_api.csv);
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

`DataFrame.fillna` tem testes Connect para NULL/NaN numérico com subset, valores
incompatíveis em colunas STRING/BOOLEAN, preenchimento textual global e por
coluna, e preservação de colunas não selecionadas. `dropna` cobre subsets,
thresholds e exclusão de linhas com NULL/NaN. Resolução de nomes, outros tipos,
coerções e diagnósticos ainda não foram validados diferencialmente.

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

`cardinality(array_or_map)` e `size(array_or_map)` usam o mesmo override Rust. Os testes SQL focais cobrem `List`, `LargeList`, `FixedSizeList` e `Map`, arrays/mapas preenchidos e vazios, elementos/valores NULL e o retorno de NULL ou `-1` para entrada NULL conforme ANSI e `spark.sql.legacy.sizeOfNull`. Connect/PySpark, overflow, diagnósticos exatos e comparação diferencial ainda não foram cobertos.

`aggregate` e `reduce` usam a função higher-order do DataFusion pelo caminho Rust. Testes SQL exercitam os aliases, lambda `finish`, arrays vazios/NULL, membros NULL, acumulador BIGINT e overflow com `try_add`; coerções, tipos aninhados e diagnósticos completos continuam sob auditoria.

`reverse` tem override Rust para texto UTF-8 por ponto de código, bytes binários e arrays Arrow; testes SQL e Connect cobrem texto multibyte/combining, BINARY e arrays com NULL, vazios ou NULL. Testes SQL também verificam os tipos físicos `Utf8View` e `BinaryView`. `FixedSizeBinary`, tipos Large, arrays aninhados, serialização do cliente Python e comparação diferencial continuam pendentes.

`greatest` e `least` ignoram argumentos NULL individuais e retornam NULL quando todos os argumentos são NULL. Testes SQL focais também cobrem coerção INT/DOUBLE e comparação lexicográfica de strings; NaN/infinito, DECIMAL, tipos temporais/complexos, collations e diagnósticos seguem pendentes de comparação com Spark.

`substring`/`substr` têm UDF Rust próprio: strings são fatiadas por ponto de código e BINARY por byte; posição zero começa no primeiro elemento, posições negativas contam do fim, comprimento negativo produz vazio e NULLs são propagados. SQL testa `FROM/FOR`, Unicode, aliases, BINARY e tipos Arrow comuns, Large e View. Connect servidor também cobre chamadas diretas e NULLs; serialização PySpark, overflow/ANSI para valores fora de INT, `FixedSizeBinary`, collations e diagnósticos exatos permanecem pendentes.

`trim`, `btrim`, `ltrim` e `rtrim` usam UDFs Rust com conjuntos de caracteres e direção Spark. Os testes SQL cobrem sintaxe BOTH/LEADING/TRAILING, Unicode, espaço padrão, conjunto customizado, conjunto vazio e propagação de NULL; `btrim` também funciona com entrada e conjunto BINARY. Um teste Connect de servidor cobre chamadas nativas, conjuntos customizados e NULL; a serialização pelo frontend PySpark, collations, tipos Large e diagnósticos exatos permanecem pendentes.

`get(array, index)` usa índice zero-based e retorna NULL para índice negativo ou fora dos limites. Testes SQL e Connect cobrem acesso inicial/final, índice inválido, array NULL, índice NULL e elemento NULL. Coerções adicionais e diagnósticos exatos ainda são parciais.

`array_position(array, element)` retorna a primeira posição em base 1 como LONG, zero quando não encontra e NULL para array ou valor NULL. SQL e Connect cobrem duplicatas, membros NULL, coerção numérica e NaN; coerções para tipos complexos e diagnósticos ainda estão sob auditoria.

`array_insert(array, pos, value)` tem testes SQL e Connect para índices positivos e negativos, padding com NULL além dos limites, entradas NULL e índice zero inválido. O motor agora coloca o NULL de padding antes do valor inserido para posições negativas fora do array, conforme a semântica Spark. Coerções, modo legado de índice negativo, limites de tamanho e payloads exatos de erro ainda são parciais.

`sequence(start, stop[, step])` tem testes SQL para limites inclusivos, direção implícita/explícita, step inválido, argumentos NULL, promoção de inteiros e limites `i64`, datas com intervalos mensais e timestamps com intervalos diários. Connect cobre sequências inteiras ascendentes/descendentes e step NULL; datas/timestamps pelo Connect e payloads exatos de erro permanecem pendentes.

`array_join(array, delimiter[, nullReplacement])` tem cobertura focal em SQL local e Spark Connect para ignorar NULLs sem substituto, aplicar o texto de substituição e propagar NULL em array, delimiter ou substituto explicitamente nulo. Coerção de tipos, collation e metadados CHAR/VARCHAR ainda estão sob auditoria.

`array_compact(array)` usa uma UDF Rust que remove somente elementos NULL do nível externo, mantendo array NULL e valores nulos em arrays internos. Testes SQL e Connect cobrem esses casos; a UDF aceita Arrow List/LargeList e tem limite local de 8 milhões de elementos de saída. Outros tipos Arrow, coerção e diagnósticos permanecem pendentes.

`arrays_overlap(a1, a2)` compara elementos após coerção para um tipo comum e preserva a regra ternária de NULL do Spark: sem interseção, listas não vazias com elemento NULL resultam em NULL; lista vazia resulta em `false`. Testes SQL e Connect incluem NaN e coerção INT/BIGINT. Tipos aninhados/collation e diagnósticos exatos permanecem parciais.

`array_append` e `array_prepend` têm testes SQL e Connect para ordem, NULLs existentes, elemento NULL e array NULL. Os caminhos usam o provider nested padrão do DataFusion; coerção de tipos, arrays aninhados e diagnósticos ainda não foram comparados de forma diferencial.

`array_distinct` tem testes SQL e Connect para manter a primeira ocorrência, remover duplicatas, reter um NULL e propagar array NULL. Igualdade para NaN/tipos complexos, coerções e diagnósticos continuam em auditoria.

`array_min` e `array_max` usam UDFs Rust próprias. Testes SQL e Connect verificam seleção min/max em INT e STRING, NULLs internos/externos, arrays vazios e a ordenação de NaN prevista pelo Spark. Ordenação de tipos aninhados, coerções e diagnósticos permanecem parciais.

`array_repeat(element, count)` é executada em Rust; o adapter aplica a coerção do contador para INT, retorna array NULL para contador NULL e array vazio para contadores zero/negativos. Teste SQL cobre esses casos e elementos NULL. Há limite de 8 milhões de elementos por avaliação; limites grandes e coerções de tipos complexos ainda não foram comparados.

`array_sort(array, comparator)` tem teste focal SQL para ordem ascendente, NULL no fim, NaN, entrada NULL/vazia e comparator reverso; um comparator que retorna NULL deve falhar. Coerções do comparator e ordenação de tipos complexos seguem parciais.

`element_at` e `try_element_at` têm testes SQL; `try_element_at` também tem teste Connect para arrays/mapas, índices positivos/negativos, NULLs, limite fora do array com ANSI ligado/desligado e erro de índice zero. Tipos complexos e mensagens exatas permanecem parciais.

`DataFrame.join(using_columns=...)` no Connect projeta uma única coluna de chave Spark e mantém a ordem das colunas não chave em INNER/LEFT; SEMI/ANTI retornam apenas colunas da esquerda. A auditoria reproduz falha em RIGHT/FULL OUTER quando os lados também têm nomes de colunas não chave duplicados, caso que requer suporte de schema com nomes duplicados.

`DataFrame.drop(*cols)` no Connect compara nomes literais das colunas: um nome que contém ponto é removido como nome inteiro, nomes ausentes não alteram o schema e as linhas de entrada são preservadas. O teste focal cobre esse caminho de nomes string; `Column` expressions, nomes duplicados e mensagens de erro ainda precisam de auditoria.

`DataFrame.selectExpr(*expr)` agora aceita o `ExpressionString` enviado pelo cliente Connect e analisa cada expressão SQL no schema da relação usando o parser DataFusion no motor Rust. O teste cobre `age * 2 AS doubled` com literal Spark INT e `CAST(NULL AS INT)`. Dialeto SQL Spark completo, diagnóstico de análise e serialização real pelo cliente Python ainda precisam de comparação: `crates/engine-connect/tests/native_connect_select_expr.rs`.

`DataFrame.toDF(*cols)` renomeia as colunas pela posição e preserva dados, tipos e ordem do schema. O Connect valida quando a quantidade de nomes difere da largura do schema; a mensagem de erro ainda difere do Spark, e validação Python de argumentos não string não faz parte do protobuf: `crates/engine-connect/tests/native_connect_dataframe_to_df.rs`.

`DataFrame.offset(num)` tem teste server-side para offsets 0, 1, iguais à cardinalidade e maiores que a cardinalidade usando uma entrada ordenada. A implementação delega ao `NativeSession.limit`; erros negativos e comparação diferencial ampla ainda precisam de auditoria: `crates/engine-connect/tests/native_connect_dataframe_offset.rs`.

`struct(col1, ...)` no Connect preserva os nomes das colunas de entrada, com NULLs e tipos dentro do struct Arrow; a validação focal não cobre nomes de expressões arbitrárias nem `named_struct`.

`map_keys` e `map_values` têm teste SQL para arrays de saída, tipos/nulabilidade dos elementos, valores NULL e mapas vazio/NULL. O teste ordena os resultados antes da comparação porque Spark não garante ordem de iteração de mapas. Duplicatas de chaves, coerções e diagnósticos ainda estão sob auditoria: `crates/engine-sql/tests/native_sql_map_extractors_compat.rs`.

`regexp_instr` também conta a posição 1-based por code point Unicode após a correção Spark 4.3.0 do [SPARK-57932](https://issues.apache.org/jira/browse/SPARK-57932); a posição depois de um emoji agora corresponde ao índice 2. O teste cobre caracteres suplementares e ausência de match. Dialeto Java, índice de grupo, coerções e erros permanecem pendentes: `crates/engine-sql/tests/native_sql_regexp_instr_compat.rs`.

`first` e `last` foram validadas em SQL para NULL inicial/final, `ignoreNull=true` e entrada global vazia. Spark exige que `isIgnoreNull` seja BOOLEAN constante na análise, enquanto o provider atual só detecta NULL ou valores inconsistentes durante execução; ordem após shuffle e erros exatos seguem pendentes: `crates/engine-sql/tests/native_sql_first_last_compat.rs`.

`map_from_arrays` e `map_from_entries` passaram em teste SQL para entradas vazias/NULL, valores e entries NULL, mismatch de comprimentos, chave NULL e erro de chave duplicada sob a política padrão. A ordem não é assumida; políticas não padrão de deduplicação, igualdade de chaves complexas e diagnósticos exatos continuam parciais.

`map_concat` passou em teste SQL para combinação de vários mapas, entradas vazias/NULL, valores NULL e colisões de chave. `spark.sql.mapKeyDedupPolicy` agora expõe `EXCEPTION` (padrão) e `LAST_WIN` ao provider DataFusion; igualdade de chaves complexas e mensagens exatas permanecem parciais.

`date_format` tem teste SQL para larguras numéricas Spark (`M/d/yy`, `MM/dd/yyyy`), nomes de dia/mês, NULL e fuso `XXX` em `America/Los_Angeles`. O parser de timestamp mantém conversão própria; outras variantes de fuso e a cobertura completa dos padrões Java seguem parciais.

`DataFrame.distinct()` no Connect tem teste focal para deduplicar todas as colunas, incluindo linhas idênticas com chave NULL, e preservar schema e colunas. Subsets, deduplicação com watermark e paridade diferencial seguem pendentes.

`DataFrame.unionByName()` no Connect alinha colunas pela ordem do schema esquerdo e, com `allowMissingColumns=true`, adiciona colunas exclusivas da direita com NULL tipado no lado ausente. O teste focal também cobre reordenação sem padding; resolução case-sensitive, ambiguidades e coerções adicionais seguem pendentes.

`DataFrame.sort`/`orderBy` tem teste Connect com ordenação global por duas chaves, direções ASC/DESC independentes e NULLS FIRST/LAST em entradas distribuídas por duas partições. O teste confirma também o alias entre os métodos. Ordinais, expressões complexas, serialização do frontend Python e os diagnósticos de listas `ascending` ainda não foram auditados. Evidência: `crates/engine-connect/tests/native_connect_dataframe_sort_multi_column.rs` e `native_connect_sort.rs`.

`filter(array, lambda)` tem testes SQL e Connect para lambdas de elemento e índice, arrays vazios/NULL, predicado NULL, elementos NULL e tipo INT preservado. Testes focais passaram após corrigir somente expectativas de schema/cálculo nos testes; igualdade para tipos complexos e diagnósticos permanecem parciais.

`transform(array, lambda)` tem testes SQL e Connect para lambdas com um/dois argumentos, elementos NULL e arrays NULL/vazios. A AST SQL agora converte literais inteiros sem sufixo dentro de `i32` para `INT`, inclusive em lambdas; o teste cobre `SELECT 1`, `transform(array(1,2), x -> x + 1)`, `array_repeat(1,1)`, limites i32, sufixo `L`, overflow, `ORDER BY 1` e `LIMIT 1`. Instruções DDL/DML, outros contextos e diagnósticos ainda precisam de auditoria.

`add_months(date, months)` agora usa UDF Rust com coercão de contador para INT, retorna DATE e limita o dia ao último dia do mês alvo. Testes SQL e Connect cobrem fins de mês, ano bissexto, deslocamento negativo, NULL e contador literal não convertido. TIMESTAMP, overflow/modo ANSI e mensagens exatas continuam parciais.

`array_union` tem testes SQL e Connect para a ordem da primeira ocorrência ao combinar os arrays, remoção de duplicatas/NULLs repetidos e propagação de array NULL. O DataFusion nested provider ainda requer validação de coerção, igualdade de NaN/estruturas e diagnósticos.

`array_intersect` e `array_except` têm testes SQL e Connect que verificam a ordem baseada no primeiro array, remoção de duplicatas, tratamento de elementos NULL e propagação de array NULL. Coerção, igualdade para NaN/valores complexos e diagnósticos do provider nested ainda não foram validados por completo.

`sort_array` tem testes SQL e Connect para ordem ascendente e descendente, NULLs no início/fim, NaN e array NULL. A ordenação de tipos complexos, coerções e diagnósticos continuam parciais. O Spark documenta essa ordem de NULLs e NaN na [referência da função para 4.3](https://spark.apache.org/docs/4.3.0/api/sql/array-functions/).

`flatten` tem testes SQL e Connect para concatenação ordenada e propagação de NULL do array externo ou de um array interno. O Spark define NULL em qualquer elemento de primeiro nível como resultado NULL; tipos/coerções, arrays vazios, níveis adicionais e diagnósticos ainda não foram cobertos.

`arrays_zip` tem testes SQL e Connect para padding com NULL até o tamanho do maior array, preservação de elementos NULL, array NULL e array vazio. Os testes SQL cobrem nomes numéricos dos campos do construtor; Connect preserva os nomes das colunas de entrada. Coerções, estruturas mais profundas e diagnósticos exatos permanecem parciais.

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

`RDD.partitionBy` tem testes locais para hashes Java de i32/i64/String, chaves iguais, repetibilidade, chave `None`, partição customizada em Rust, preservação das linhas e rejeição de índices fora do intervalo ou número de partições zero. Isso valida `HashPartitioner` Rust para esses tipos e o contrato do particionador Rust; `portable_hash` padrão do PySpark, `partitionFunc` Python customizada e shuffle distribuído permanecem sem suporte.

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

O teste Connect `native_connect_writer_v2_memory.rs` valida create, append com
schema igual, rejeição de schema divergente sem alterar linhas armazenadas,
create duplicado e createOrReplace. `overwrite`, caminhos, falhas de IO e
comparação diferencial ampla com Spark permanecem sem essa cobertura.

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
`endswith(left, right)` possui teste SQL focal para entradas STRING/BINARY, comparação literal sensível a maiúsculas, sufixo Unicode, sufixo vazio e propagação de `NULL`. A função continua parcial: collations explícitas do Spark ainda não foram verificadas. Evidência: `crates/engine-sql/tests/native_sql_endswith_compat.rs`.

`exists(array, pred)` e `forall(array, pred)` têm testes SQL focais para lambdas de um e dois argumentos, arrays vazios e nulos, e a lógica de três valores de `NULL`. `exists` é reescrito antes do parser SQL para preservar `EXISTS (SELECT ...)`; há teste para subquery, strings e comentários não serem reescritos. Os casos cobertos passaram, mas a comparação diferencial ampla com Spark ainda falta. Evidências: `crates/engine-sql/tests/native_sql_exists_forall_compat.rs` e `crates/engine-sql/tests/native_sql_forall_compat.rs`.

`concat_ws` passou no teste SQL focal para valores escalares e arrays, remoção de valores NULL, separador NULL, chamada só com separador e coerção de INT/BOOLEAN para STRING. A cobertura segue parcial para outros tipos compatíveis e para comparação diferencial ampla. Isso corresponde aos casos documentados no [Spark SQL 4.3.0](https://spark.apache.org/docs/4.3.0/sql-ref-functions-builtin.html). Evidência: `crates/engine-sql/tests/native_sql_concat_ws_compat.rs`.

`contains(left, right)` tem teste SQL focal com STRING/BINARY, Unicode, busca vazia, sensibilidade a maiúsculas e propagação de NULL. Um teste diferencial adicional valida `contains('Straße' COLLATE de_CI_AI, 'STRASSE') = true` no Spark 4.3.0. Coerções restantes e cobertura ampla de collations ainda precisam de auditoria. Evidências: `crates/engine-sql/tests/native_sql_contains_compat.rs`, `crates/engine-sql/tests/native_sql_collation_unicode_compat.rs` e `crates/engine-connect/tests/native_connect_startswith.rs`.

Connect `startswith`, `endswith` e `contains` agora chamam os providers registrados na sessão, em vez de helpers DataFusion que não aceitavam todos os tipos Spark, como BINARY. Os testes SQL e Connect cobrem substrings/prefixos/sufixos em STRING/BINARY, Unicode, sensibilidade a caixa e NULL; o teste de collation também verifica `startswith('Æble' COLLATE da_CI, 'æ')`. As demais collations e a serialização pelo cliente PySpark continuam sem validação ampla. Evidências: `crates/engine-sql/tests/native_sql_collation_unicode_compat.rs` e `crates/engine-connect/tests/native_connect_startswith.rs`.

`left` e `right` agora usam UDFs Rust próprios, pois o provider DataFusion anterior devolvia parte da string para comprimento negativo, enquanto o Spark retorna string vazia. Os testes cobrem Unicode por code point, comprimento zero/negativo/maior que a entrada, STRING como comprimento, vazios e NULL; Connect cobre Unicode e negativo. A documentação Spark 4.3.0 também define resultado vazio quando o comprimento é menor ou igual a zero. Coerções restantes e serialização do cliente Python seguem parciais. Evidências: `crates/engine-sql/tests/native_sql_left_right_compat.rs` e `crates/engine-connect/tests/native_connect_startswith.rs`.

Operadores bitwise: `&`, `|`, `^` e `~` preservam o tipo integral e os shifts
(`<<`/`shiftleft`, `>>`/`shiftright`, `>>>`/`shiftrightunsigned`) aceitam
INT/BIGINT, promovem TINYINT/SMALLINT a INT e mascaram a distância como Java.
O `SparkSqlDialect` do sqlparser não aceita `<<`/`>>`/`>>>` e o DataFusion não
planeja `~`; `spark_dialect.rs` estende o dialeto (precedência do Spark: shifts
entre `+`/`-` e `&`, `~` acima de `*`) e registra `~` como UDF Rust. O mesmo
dialeto tipa literais com expoente (`1.0E308`, `1e2`) como DOUBLE, como o
Spark; `parse_float_as_decimal` os transformava em DECIMAL fora de faixa. Expressões do
`selectExpr` no Connect passam pelo mesmo dialeto.

`array(...)` com elementos DECIMAL e FLOAT/DOUBLE usa DOUBLE como tipo comum,
como o `findWiderTypeForTwo` do Spark; a união de tipos do DataFusion escolhia
DECIMAL e falhava com NaN (`spark_array.rs`). Outras funções com tipo comum
(`coalesce`, `greatest`, `CASE`, `IN`) ainda não receberam essa regra. Evidência:
`crates/engine-sql/tests/native_sql_bitwise_compat.rs`.

`length` passou no teste SQL para contar code points Unicode de STRING, preservando espaços finais, e bytes de BINARY, incluindo zeros internos/finais, com NULL e entradas vazias. Coerções e comparação diferencial ampla ainda faltam; essa contagem segue a definição do [Spark SQL 4.3.0](https://spark.apache.org/docs/4.3.0/sql-ref-functions-builtin.html). Evidência: `crates/engine-sql/tests/native_sql_length_compat.rs`.

`bit_length` e `octet_length` têm UDFs Rust no SQL e Connect. Testes verificam contagem de bytes UTF-8 e BINARY, tipos Arrow comuns/view/large, valores vazios e NULL, com retorno INT. Coerções implícitas e comparação diferencial ampla seguem pendentes; evidências: `crates/engine-sql/tests/native_sql_byte_length_compat.rs` e `crates/engine-connect/tests/native_connect_byte_length.rs`.

`replace(str, search[, replace])` usa UDF Rust no SQL local e Connect: aceita o replacement opcional como string vazia, remove todas as ocorrências em matching UTF-8 binário, deixa a entrada inalterada para busca vazia e propaga NULL. Para a collation `UNICODE_CI`, o teste adicional valida replacement não sobreposto por igualdade ICU (`replace('Ääa', 'ä', 'x') = 'xxa'`). Outras collations, coerções e mensagens de erro ainda aguardam cobertura diferencial. Evidências: `crates/engine-sql/tests/native_sql_replace_compat.rs`, `crates/engine-sql/tests/native_sql_collation_unicode_compat.rs` e `crates/engine-connect/tests/native_connect_replace.rs`; comportamento de dois argumentos e de busca vazia foi conferido no código oficial do [Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/common/unsafe/src/main/java/org/apache/spark/sql/catalyst/util/CollationAwareUTF8String.java).

`regexp_replace` agora conta `position` por code point Unicode, incluindo caracteres suplementares, como corrigido no Spark 4.3.0 pelo [SPARK-57932](https://issues.apache.org/jira/browse/SPARK-57932). Os testes SQL e Connect cobrem a posição 1-based, todas as ocorrências, ausência de correspondência e NULL. Dialeto completo de regex Java, grupos de replacement, coerções, erros e serialização cliente PySpark permanecem sob auditoria: `crates/engine-sql/tests/native_sql_regexp_replace_compat.rs` e `crates/engine-connect/tests/native_connect_regexp_replace.rs`.

`map_entries` tem testes SQL e Connect para o formato `ARRAY<STRUCT<key,value>>`, tipos e nulabilidade, valores NULL, mapa vazio e mapa NULL. A ordem do array é não especificada no Spark e não é assumida nos testes. Outros tipos de chave/valor e coerções continuam pendentes: `crates/engine-sql/tests/native_sql_map_entries_compat.rs` e `crates/engine-connect/tests/native_connect_map_entries.rs`.

`mode(col[, deterministic])` tem testes SQL e Connect para ignorar NULL, desempate pelo menor valor com modo determinístico e resultado NULL para grupos sem valores. Tipos complexos, normalização de NaN/zero negativo, collation, validação do argumento, cliente PySpark e `mode() WITHIN GROUP` continuam sem paridade provada: `crates/engine-sql/tests/native_sql_mode_compat.rs` e `crates/engine-connect/tests/native_connect_mode.rs`.

Os extratores `year`, `month`, `day`/`dayofmonth`, `dayofweek`, `dayofyear` e `quarter` têm cobertura SQL de datas dos anos 0001–9999, ano bissexto, NULL e TIMESTAMP_LTZ no fuso da sessão em microssegundos. TIMESTAMP_NTZ, conversão de strings, outras unidades temporais e transições DST ainda precisam de validação: `crates/engine-sql/tests/native_sql_calendar_extract_compat.rs`.

`to_date` tem testes SQL/Connect para retorno DATE, cast padrão e formato explícito, NULL e janela `yy` do Spark: `69` vira 2069 e `68` vira 2068. O teste SQL também cobre data/padrão inválidos com ANSI ligado/desligado. Outros tipos aceitos, padrões, coerções e erros exatos seguem parciais: `crates/engine-sql/tests/native_sql_to_date_compat.rs` e `crates/engine-connect/tests/native_connect_to_date.rs`.

`try_divide` tem testes SQL/Connect para `DOUBLE` em operandos INT/LONG/DOUBLE, divisor zero, sinais e NULLs. O provider ainda não aceita Decimal ou dividendos INTERVAL como Spark 4.3; precisão de inteiros grandes e mensagens de erro também precisam de comparação diferencial: `crates/engine-sql/tests/native_sql_try_divide_compat.rs` e `crates/engine-connect/tests/native_connect_try_divide.rs`.

`conv` tem testes SQL/Connect para bases binária/hexadecimal, espaços ASCII, sinais, dígitos/bases inválidos, vazios, NULLs e overflow de 64 bits com ANSI on/off. O UDF marca a saída como nullable porque bases inválidas geram NULL mesmo com argumentos não nulos. Coerções de tipos decimais/complexos e erro exato das bases continuam parciais: `crates/engine-sql/tests/native_sql_conv_compat.rs` e `crates/engine-connect/tests/native_connect_conv.rs`.

`instr(str, substr[, start[, occurrence]])` tem testes SQL/Connect para busca sobreposta, direção positiva/negativa, ocorrência explícita, Unicode, início zero/fora da faixa e NULLs; o SQL também verifica erro para ocorrência zero. O teste de collation acrescenta `instr('hello İ' COLLATE tr_CI, 'i') = 7`. Outras collations, coerções, diagnóstico exato e serialização do cliente PySpark ainda faltam: `crates/engine-sql/tests/native_sql_instr_compat.rs`, `crates/engine-sql/tests/native_sql_collation_unicode_compat.rs` e `crates/engine-connect/tests/native_connect_instr.rs`.

`COLLATE` usa chaves do ICU4X para Unicode e locales, incluindo os exemplos de igualdade `ﬁ = fi` em `UNICODE_CI`, distinção `ß != ss` em `de_CI` e regras turcas de `tr_CI`. O Spark usa ICU4J; a versão de dados do ICU4X não foi certificada idêntica em todas as 1.164 collations. A suíte focal cobre os casos citados, `contains`, `replace`, `startswith`, `instr`, a sugestão `en_USA` e o erro de tipo de `locate`; a suíte focal verifica sv/da/is/zh, mas a lista ampla p127 do Spark retornou ordem diferente de consultas com subconjuntos e requer investigação antes de declarar paridade universal.

`overlay(input, replace, pos[, len])` tem testes SQL/Connect STRING/BINARY para comprimento omitido/zero/positivo/negativo, Unicode e propagação de NULL. O cálculo substitui `len` caracteres a partir da posição e deixa o restante seguinte intacto; a borda Spark de `pos = INT_MIN`, collations, coerções e serialização do cliente PySpark ainda precisam de validação: `crates/engine-sql/tests/native_sql_overlay_compat.rs` e `crates/engine-connect/tests/native_connect_overlay.rs`.

`try_add` tem testes SQL/Connect para soma INT normal, NULLs e overflow INT/BIGINT retornando NULL com ANSI ligado e desligado. Decimal, intervalos e coerções de data/hora aceitos por `+`, além da serialização do cliente PySpark, ainda não têm suporte validado: `crates/engine-sql/tests/native_sql_try_add_compat.rs` e `crates/engine-connect/tests/native_connect_try_add.rs`.


`map_filter` tem teste SQL para predicado com chave/valor, descarte de predicados NULL, preservação de valores NULL quando selecionados, mapas NULL/vazios e tipo MAP de saída. Coerções e diagnósticos ainda estão pendentes: `crates/engine-sql/tests/native_sql_map_filter_compat.rs`.

`zip_with` tem teste SQL para arrays de tamanhos diferentes (preenchidos com NULL), arrays/elementos NULL, arrays vazios e lambdas aninhadas com arrays aninhados. Coerções, arrays large/view e diagnósticos seguem pendentes: `crates/engine-sql/tests/native_sql_zip_with_compat.rs`.

`transform_keys` tem teste SQL para mapas preenchidos/NULL/vazios, valores NULL, tipo MAP e colisões de chaves transformadas sob políticas padrão e `LAST_WIN`. Outros tipos, coerções e diagnósticos seguem parciais: `crates/engine-sql/tests/native_sql_transform_keys_compat.rs`.

`map_zip_with` tem teste SQL para união de chaves, valores NULL passados à lambda quando a chave falta no outro mapa, resultado NULL da lambda, mapas NULL/vazios e tipo MAP de saída. Chaves duplicadas de entrada, coerções e diagnósticos seguem pendentes: `crates/engine-sql/tests/native_sql_map_zip_with_compat.rs`.

`transform_values` tem teste SQL para transformação mantendo chaves e ordem, valores NULL de entrada/saída, mapas NULL/vazios e tipo MAP. Tipos complexos, coerções e diagnósticos seguem pendentes: `crates/engine-sql/tests/native_sql_transform_values_compat.rs`.

`grouping_id` tem testes SQL para `GROUPING SETS`, `CUBE` e `ROLLUP`, argumento omitido e explícito, posições dos bits, erro para argumentos fora de ordem/parciais e uso fora de grouping analytics, além do limite de 64 expressões. A saída é BIGINT; diagnóstico exato, expressões de agrupamento duplicadas e entradas vazias ainda precisam de comparação diferencial: `crates/engine-sql/tests/native_sql_grouping_id_compat.rs`.

No Connect, `map_filter`, `map_zip_with` e `transform_values` também têm testes server-side via protobuf para as lambdas e casos NULL, vazio e tipos MAP descritos acima. A serialização dos wrappers Python e tipos/coerções mais amplos permanecem pendentes: `crates/engine-connect/tests/native_connect_map_filter.rs`, `crates/engine-connect/tests/native_connect_map_zip_with.rs` e `crates/engine-connect/tests/native_connect_transform_values.rs`.

O Connect também exercita `grouping_id()` e `grouping_id(a,b)` por SQL com `GROUPING SETS`, validando BIGINT e posições dos bits. A serialização do wrapper Python ainda não foi testada: `crates/engine-connect/tests/native_connect_grouping_id.rs`.

`map_contains_key` tem teste SQL para chaves presentes/ausentes, mapa e chave NULL, mapa vazio, igualdade estrutural de chaves STRUCT, saída BOOLEAN e modos ANSI ligado/desligado. Coerções inválidas e diagnósticos exatos seguem pendentes: `crates/engine-sql/tests/native_sql_map_contains_key_compat.rs`.

`date_from_unix_date` tem teste SQL para saída DATE32, dia epoch, dias positivos/negativos, data bissexta, NULL, entrada BIGINT e limites INT32. Overflow de BIGINT fora da faixa INT32 e diagnóstico ANSI ainda precisam de validação: `crates/engine-sql/tests/native_sql_date_from_unix_date_compat.rs`.

`mode() WITHIN GROUP (ORDER BY col)` agora tem teste SQL para desempate por menor/maior valor em ASC/DESC, NULLs, entradas vazias, tipo preservado e formas inválidas. Collation, valores complexos e diagnósticos exatos continuam pendentes: `crates/engine-sql/tests/native_sql_mode_within_group_compat.rs`.

Os wrappers PySpark `map_contains_key` e `date_from_unix_date` também chegam ao provider nativo via Connect server-side, com casos de ANSI para membership e saída DATE32 para dias Unix. A serialização cliente PySpark e erros de coerção/overflow ainda precisam de prova: `crates/engine-connect/tests/native_connect_map_contains_key.rs` e `crates/engine-connect/tests/native_connect_date_from_unix_date.rs`.

`from_unixtime(unix_time[, fmt])` tem testes SQL para string, segundos negativos/epoch/positivos/ano 9999, formato padrão/customizado, NULL e timezone da sessão. A saída agora usa o offset local ao formatar tokens de fuso. Frações de segundo, padrões Spark não cobertos, DST e coerções continuam pendentes: `crates/engine-sql/tests/native_sql_from_unixtime_compat.rs`.

`regexp_extract` e `regexp_extract_all` têm teste SQL para grupos padrão/explícitos, grupo opcional não correspondido, ausência de match, Unicode suplementar, NULLs, índices e padrões inválidos. `regexp_extract_all` retorna ARRAY<STRING> com elemento nullable no schema, e a função preenche grupo opcional não correspondido com string vazia. O dialeto Java de regex e mensagens exatas seguem pendentes: `crates/engine-sql/tests/native_sql_regexp_extract_compat.rs`.

`str_to_map` tem teste SQL para delimitadores regex padrão/customizados, segmentos sem valor, vazios e trailing, NULLs, tipo/schema MAP, colisões de chave sob EXCEPTION/LAST_WIN e ANSI ligado/desligado. Paridade do dialeto Java regex e padrões de largura zero ficam pendentes: `crates/engine-sql/tests/native_sql_str_to_map_compat.rs`.

`from_unixtime`, `regexp_extract`, `regexp_extract_all` e `str_to_map` também têm testes Connect server-side para os comportamentos descritos acima. Padrões Java regex, coerções completas e serialização pelo cliente PySpark ainda não foram validados: `crates/engine-connect/tests/native_connect_from_unixtime.rs`, `crates/engine-connect/tests/native_connect_regexp_extract.rs` e `crates/engine-connect/tests/native_connect_str_to_map.rs`.

## Catálogo de sessão e escrita em tabelas

`saveAsTable`, `insertInto` e `writeTo` usam um catálogo compartilhado por todas
as sessões do servidor, como o `SharedState.externalCatalog` do Spark 4.3.
`spark.sql.catalogImplementation` vem de `SPARK_RUST_CATALOG_IMPLEMENTATION`
na partida: `in-memory` (padrão do Spark) guarda os metadados só no processo;
`hive` os persiste em `metastore_db/spark-rust-catalog.json` (no lugar do Derby,
sem JVM). O warehouse padrão é `./spark-warehouse` (`SPARK_RUST_WAREHOUSE_DIR`);
tabelas gerenciadas do banco `default` ficam em `<warehouse>/<tabela>`.

- `saveAsTable` segue `CreateDataSourceTableAsSelectCommand` e
  `PreprocessTableCreation`: modos, `LOCATION_ALREADY_EXISTS`, opção `path`
  para tabela externa, validações de append (formato, local, colunas,
  partições), resolução por nome, casts ANSI de store assignment e schema
  `asNullable` com colunas de partição no fim.
- `insertInto` resolve por posição e aplica os mesmos casts.
- `writeTo` em `spark_catalog` cria `V1Table`s: `create`/`replace`/
  `createOrReplace` funcionam; `append`/`overwrite`/`overwritePartitions`
  retornam `UNSUPPORTED_FEATURE.TABLE_OPERATION`, como o `TableCapabilityCheck`.
- Cada sessão desativa o cache de listagem de arquivos do DataFusion, pois o
  Spark relista os arquivos após cada escrita.

`spark.sql` executa no catálogo `CREATE/DROP DATABASE|SCHEMA|NAMESPACE`
(`IF [NOT] EXISTS`, `COMMENT`, `LOCATION`, `CASCADE`), `DROP TABLE [IF EXISTS]`
(também remove views temporárias; tabela gerenciada apaga os dados),
`SHOW DATABASES|SCHEMAS [LIKE]`, `SHOW TABLES [FROM|IN db] [LIKE]` (padrão do
`StringUtils.filterPattern`; tabelas do banco e depois views temporárias) e
`USE`, que muda o banco dos nomes sem qualificação. Bancos ficam em
`<warehouse>/<db>.db` e são persistidos no modo `hive`. Views temporárias
ocultam tabelas de mesmo nome do banco atual.

A API `spark.catalog.*` (relação Connect `Catalog`) cobre `currentDatabase`,
`setCurrentDatabase`, `listDatabases`/`getDatabase`/`databaseExists`,
`listTables`/`getTable`/`tableExists`, `listColumns`, `dropTempView`,
`dropTable`, `createDatabase`/`dropDatabase`, `refreshTable`, `truncateTable`,
`getTableProperties` e `currentCatalog`/`setCurrentCatalog`/`listCatalogs`
(só `spark_catalog`), com as linhas e erros do `SparkConnectPlanner`
(`native_connect_catalog_api.rs`).

Tabelas com `bucketBy`/`sortBy` gravam um arquivo por bucket como o Spark
(`pmod(murmur3(colunas, 42), n)`, sufixo `_NNNNN` no nome, linhas ordenadas
pelo `sortBy`), guardam o `BucketSpec` no catálogo e exigem o mesmo spec no
append; `insertInto` grava nos buckets da tabela. A leitura não usa poda de
buckets nem joins por bucket. `MERGE INTO` (`DataFrame.mergeInto`) falha como
em tabelas V1 do Spark (`UNSUPPORTED_FEATURE.TABLE_OPERATION`).

`listFunctions`/`getFunction`/`functionExists` enxergam só as funções builtin
do Spark 4.3 (`spark_builtin_functions.rs`, gerado de `spark_sql_builtin.csv`
por `tools/gen_spark_builtin_functions.py`): linhas como o `makeFunction` do
Spark (sem catálogo/namespace, `isTemporary = true`), mas `description` e
`className` saem NULL. Nome qualificado por banco não resolve builtins, e
`getFunction` ausente falha com `UNRESOLVED_ROUTINE`. UDFs Python registradas
ainda não aparecem.

`listViews` segue `SHOW VIEWS`, mas como não há views persistentes só lista
as temporárias (`tableType = TEMPORARY`). `listPartitions` devolve os nomes
`col=valor/...` lidos do layout de diretórios da tabela (o catálogo não
registra partições) e falha como o Spark em tabela sem partição
(`INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY`) ou em view
(`EXPECT_TABLE_NOT_VIEW`).

`analyzeTable` só valida a tabela (o motor não usa estatísticas) e devolve a
relação vazia do planner.

`getCreateTableString` monta o texto como
`ShowCreateTableCommand.showCreateDataSourceTable` (colunas com
`STRING COLLATE UTF8_BINARY`, `USING`, `OPTIONS` sem `path`, `PARTITIONED BY`,
`CLUSTERED BY`/`SORTED BY`/`INTO n BUCKETS`, `LOCATION` só em tabela externa,
`TBLPROPERTIES`); recusa view temporária e `asSerde` como o Spark. `COMMENT`
de tabela ainda não é guardado no catálogo, e o cabeçalho
`spark_catalog.db.t` não foi comparado com uma execução real do Spark.

`isCached`/`cacheTable`/`uncacheTable`/`clearCache` usam o cache local de
relações Connect com a relação `Read` de `spark.table(name)`, como o
`CacheManager` guarda o plano da tabela; tabela inexistente falha com
`TABLE_OR_VIEW_NOT_FOUND`. O casamento é pela relação exata, então
`spark.table("T").cache()` não é visto por `isCached("t")`, e `refreshByPath`
continua sem suporte.

`DESCRIBE [TABLE] nome` segue o `DescribeTableCommand` sem detalhes: linhas
`col_name`/`data_type` (`simpleString`)/`comment` e o bloco
`# Partition Information` em tabelas particionadas; funciona também em views
temporárias. `EXTENDED`/`FORMATTED`, `DESCRIBE t coluna` e partições
específicas continuam no caminho SQL genérico, e comentários de coluna não são
guardados.

Ainda faltam `clusterBy`, `ALTER TABLE` e transformações de partição V2.
