# Roadmap

## Spark SQL `encode` and `decode`

Native Rust overrides implement Spark 4's canonical charset allowlist for
`encode` and `decode`, report malformed or unmappable data, and expose the
`spark.sql.legacy.javaCharsets` and
`spark.sql.legacy.codingErrorAction` switches through session configuration.
Focused SQL coverage checks strict defaults, malformed UTF-8, UTF-16 output,
and the legacy switches. Broader JDK charset edge cases and differential
testing against Spark 4.3 remain pending. Source: [Spark 4.3 migration guide](https://spark.apache.org/docs/4.3.0/sql-migration-guide.html).

## Spark SQL `nanvl`

Spark 4.3 `nanvl` accepts FLOAT/DOUBLE values, returns the first argument's
type, selects the fallback only when the first value is NaN, and propagates a
NULL first value. The DataFusion provider widened mixed FLOAT/DOUBLE arguments
to DOUBLE, so a Rust wrapper now preserves the first argument's type and
selects between values after casting both inputs to that type. Focused SQL and
Connect tests cover mixed precision, NaN fallback, finite values and NULLs.

## Spark SQL `nullif`

Spark 4.3 returns `NULL` when the arguments compare equal and otherwise returns
the first argument, retaining its type even when comparison requires coercion
(for example, `nullif(1, 2.1D)` has INT type). DataFusion's generic
`Comparable` coercion promotes both arguments and can therefore change the
result type. The native Rust provider now simplifies to a CASE expression that
compares with Spark's normal equality coercion but preserves the original first
operand and result type; focused coverage checks mixed numeric values, equality
and NULL operands.

## Spark SQL `try_to_date`

Spark datetime pattern `yy` parses years in the fixed range 2000–2099. Chrono's
`%y` instead pivots at 1969, so dates from `69` through `99` were returned a
century too early. The native `try_to_date` path now shifts those parsed Date32
values forward by 100 years while preserving NULL results for invalid and NULL
inputs. A focused regression test checks the boundary values `68` and `69`.

## Spark SQL `nvl`

Spark 4.3 defines `nvl(expr1, expr2)` as the first argument when non-NULL and
the second otherwise; it has the same common-type and short-circuit behavior as
`coalesce`. The native DataFusion Rust provider uses `CoalesceFunc`, including
its Spark-oriented coercion rules and branch laziness. The focused test checks
both selector outcomes, NULL preservation, non-evaluation of a failing fallback
for a non-NULL first value, and numeric promotion. Focused SQL and Connect tests pass; wider differential coverage remains.

## Spark SQL `try_to_timestamp`

Spark 4.3's `try_to_timestamp` always returns NULL for invalid input, including
with ANSI mode enabled, and its output type follows `spark.sql.timestampType`.
The Rust implementation delegates parsing to DataFusion's native timestamp
provider after translating Spark datetime patterns. Audit found that lowercase
`xx` offsets were translated as `%:z` (colon required), while Spark's pattern
means `+HHMM`. The translator now uses Chrono `%z` for both `XX` and `xx`; a
Focused SQL and Connect tests cover that offset under a non-UTC session
timezone, plus invalid and NULL inputs. Other Spark pattern letters and invalid-pattern diagnostics
still need broader differential checks.

## Spark SQL `nvl2`

Spark 4.3 defines `nvl2(expr1, expr2, expr3)` as `expr2` when `expr1` is not
NULL and `expr3` otherwise; the conditional arms must have a common type. The
DataFusion 56 native Rust provider implements this by lowering to a
short-circuiting CASE and coercing both result arms to a common type. Focused
SQL coverage passes for both selector states, selected NULL values, and numeric
promotion. Broader differential tests against a running Spark 4.3 instance
remain to be added.

## Spark SQL `assert_true`

`assert_true(condition[, message])` está implementada como UDF Rust no SQL local. Testes verificam que a condição verdadeira retorna NULL e que condição falsa ou NULL gera erro de execução com a mensagem padrão ou personalizada. A checagem ainda é parcial: mensagens exatas do Spark, múltiplas linhas com falha e detalhes de avaliação vetorizada precisam de comparação diferencial.

## Spark SQL `datediff`

`datediff(endDate, startDate)` is registered as a spelling alias of the native
`date_diff` provider, preserving the Spark argument order and return type for
both SQL and Connect. Focused coverage checks positive and negative day counts,
DATE/TIMESTAMP inputs, mixed inputs, and NULL propagation. Spark 4.3 documents
both names as returning the number of days from start to end. The local test
uses the session's default timezone; non-UTC timestamp coercion still merits
differential coverage.

## Spark SQL `weekofyear`

The native Rust implementation returns the ISO week number as Spark `INT`.
Focused SQL coverage checks the documented ISO year-boundary cases, NULL, and
a `TIMESTAMP_LTZ` whose local date crosses an ISO week boundary in the session
timezone. String coercion and broader differential coverage remain pending.

## Spark SQL `any_value`

The native Rust aggregate implements Spark's optional constant BOOLEAN
`isIgnoreNull` argument, preserves the value type, respects NULLs by default,
and skips them when the flag is true. SQL and Connect tests cover omitted/true/
false options, NULL-only groups, invalid types, nonconstant options and output
types. Its chosen value is intentionally nondeterministic; broader distributed
and Spark differential coverage remains pending.

## Spark SQL `grouping(col)`

Focused SQL `GROUPING SETS` and Connect `CUBE` tests verify the grouping bits,
INT output and composition with `grouping_id`. DataFusion's Rust analyzer
resolves the function; other grouping constructs and exact error parity remain
under audit.

## Spark SQL regex helpers

`regexp_count` and `regexp_substr` have focused SQL and Connect coverage for
Unicode, NULLs, empty/no matches, lookahead/zero-width patterns, return types
and invalid regex errors. Both currently use Rust `fancy-regex`; parity across
the full Java `Pattern` dialect still needs differential testing.

1. **Núcleo local:** plano lógico, avaliação tipada, filtros, projeções,
   limites, ordenação, distinct, equi-joins e agregações. Estado: executor
   local inicial; ampliar tipos, operadores e semântica Spark.
2. **Colunar + SQL local:** integrar Arrow/DataFusion, consultas SQL e
   conectores nativos CSV, JSON, Arrow IPC, Avro, Parquet e leitura ORC. Estado: integração
   inicial implementada; faltam formatos e opções de leitura/escrita ainda não
   mapeados para DataFusion.
3. **Semântica Spark SQL:** auditar e implementar as 573 assinaturas do
   catálogo Spark 4.3.0, ampliar coerções, modo ANSI, datas/horas, tipos e
   demais diferenças sobre DataFusion. A cobertura inicial usa
   `datafusion-spark`; ainda não representa paridade completa.
   `map_contains_key(map, key)` está implementada como expressão nativa Rust
   no SQL local e no Spark Connect, com resultado nulo para mapa ou chave
   nulos; a auditoria diferencial de coerções e igualdade de chaves ainda está
   pendente.
   `cardinality(array|map)` e `size(array|map)` agora usam UDFs Rust que
   retornam `INT`, contam `List`/`LargeList`/`FixedSizeList`/`Map` e respeitam
   `spark.sql.legacy.sizeOfNull` junto com ANSI para a entrada nula; overflow,
   erros e paridade diferencial permanecem sob auditoria.
   `positive(expr)` agora está registrada em Rust como identidade numérica
   tipada, preservando o valor e a nulidade da entrada; a comparação de tipos
   numéricos aceitos e mensagens de erro continua pendente.
   `sign(expr)` e `log1p(expr)` agora usam UDFs Rust compartilhadas por SQL local
   e Connect; ambas retornam `DOUBLE`, aceitam tipos numéricos, propagam `NULL`
   e preservam NaN/infinito e zero com sinal conforme as operações IEEE 754.
   Conversões numéricas extremas e mensagens de erro ainda precisam de auditoria
   diferencial contra Spark.
   `lcase` e `ucase` agora são aliases nativos Rust de `lower` e `upper` para
   SQL e Connect. Diferenças de collation e conversão Unicode ainda aguardam
   comparação diferencial.
   `trim`, `btrim`, `ltrim` e `rtrim` usam UDFs Rust no SQL local e Connect,
   preservam `NULL`, implementam o conjunto de caracteres e as formas SQL
   `BOTH`/`LEADING`/`TRAILING ... FROM ...`; `btrim` também aceita BINARY. SQL e
   Connect têm testes focais para Unicode, conjuntos customizados e NULLs.
   Collations, mensagens de análise e serialização do frontend PySpark ainda
   aguardam comparação diferencial.
   `printf` agora é alias nativo Rust de `format_string` no SQL local e Connect,
   cobrindo substituições printf-style; diagnósticos e casos de borda do
   `java.util.Formatter` ainda aguardam auditoria diferencial. Fonte:
   [PySpark printf Spark 4.3.0](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.functions.printf.html).
   `quote(str)` agora tem UDF Rust para SQL local e Connect: envolve o texto em
   aspas simples e prefixa cada aspas simples interna com barra invertida;
   propaga NULL e limita cada batch a 64 MiB. Coerções e collations seguem sob
   auditoria. Ver [`quote.md`](quote.md).
   `length(expr)` e `char_length(expr)` resolvem pelo provider Rust `SparkLengthFunc` do
   `datafusion-spark`, que cobre `Utf8`, `LargeUtf8`, `Utf8View`, `Binary`,
   `LargeBinary` e `BinaryView`; strings contam pontos de código UTF-8 e binários
   contam bytes, preservando espaços finais, bytes zero e nulos. No Connect,
   `length` e `char_length` agora passam pelo registro nativo Spark em vez do helper
   string-only do DataFusion. A paridade ainda requer auditoria diferencial;
   listas e tipos diferentes de string/binário permanecem inválidos.
   `map_concat(map, ...)` também é nativa em Rust para SQL e Connect; usa tipos
   comuns para chaves/valores e respeita `mapKeyDedupPolicy` (`EXCEPTION` ou
   `LAST_WIN`). Ainda falta validar diferencialmente mensagens de erro e
   todos os tipos aninhados coercíveis.
   `map_from_arrays(keys, values)` também tem UDF Rust própria no SQL local e
   no Connect. Ela propaga arrays externos nulos, confere comprimentos por
   linha, rejeita chaves nulas e aplica `mapKeyDedupPolicy`; a equivalência de
   coerções e mensagens de erro ainda precisa de auditoria diferencial.
   `map_from_entries(arrayOfEntries)` agora monta mapas em Rust no SQL local e
   no Connect, propaga array nulo ou entrada struct nula, rejeita chaves nulas
   e respeita `mapKeyDedupPolicy`. Coerções e mensagens de erro exatas ainda
   precisam de auditoria diferencial.
   `map_keys`, `map_values` e `map_entries` agora projetam os buffers de mapas
   Arrow em arrays Rust, preservando a sequência da representação Arrow e a
   nulidade do mapa. Spark não garante uma ordem específica para esses arrays;
   testes comparam seus elementos como coleções sem ordem. Coerções e tipos de
   colunas aninhadas ainda precisam de auditoria diferencial.
   `str_to_map` agora usa delimitadores regex, propagação de nulidade e a política
   `mapKeyDedupPolicy` em uma UDF Rust compartilhada por SQL e Connect. Collations,
   regex Java exata e detalhes de erro ainda aguardam comparação diferencial.
   `reverse(expr)` agora tem UDF Rust compartilhada por SQL local e Connect
   para strings, binários e arrays Arrow, preservando linhas nulas e elementos
   nulos. Strings válidas são revertidas por ponto de código; testes SQL também
   verificam `Utf8View`/`BinaryView`. Tipos Large, arrays aninhados, collations e
   paridade diferencial continuam pendentes.
   `array_size(array)` também está registrada como UDF Rust no SQL e no Connect;
   calcula o tamanho da primeira dimensão usando Arrow, retorna `INT` e mantém
   entradas nulas como `NULL`. Conversões de tipos de array e casos de overflow
   ainda aguardam comparação diferencial.
   `array_repeat(element, count)` agora é UDF Rust para SQL e Connect: converte
   a contagem para `INT`, repete valores nulos, retorna array nulo para contagem
   nula e array vazio para contagens não positivas; limita cada avaliação a 8
   milhões de elementos. Formas/tipos aninhados e erros exatos seguem sob
   auditoria. Ver [`array_repeat.md`](array_repeat.md) e a
   [expressão Catalyst Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/collectionOperations.scala).
   `array_compact` usa uma UDF Rust para Arrow `List`/`LargeList` no SQL local
   e no Connect; remove apenas elementos nulos do nível externo, mantém arrays
   nulos e nulidade aninhada e declara os elementos de saída como não nulos
   como em `KnownNotContainsNull`, preservando metadata do campo. Cada batch é
   limitado a 8 milhões de linhas e elementos retidos. A paridade exata de erros
   continua pendente. Fonte: [ArrayCompact no Catalyst
   Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/collectionOperations.scala).
   `array_append(array, element)` e
   `array_prepend(array, element)` usam adaptadores Rust: propagam array nulo,
   permitem adicionar elemento nulo e preservam a ordem. O tipo de saída mantém
   a nulabilidade externa, `containsNull` e metadata do elemento da entrada
   como `ArrayInsert` no Catalyst; DataFusion executa os offsets/listas e ajuda
   na coerção de tipo comum. Tipos aninhados e erros exatos seguem sob auditoria.
   Fonte: [ArrayPendBase/ArrayInsert no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/collectionOperations.scala).
   `array_remove(array, element)` reutiliza o kernel Rust `array_remove_all`,
   pois Spark remove todas as ocorrências e o `array_remove` padrão do DataFusion
   remove só a primeira; os casos de igualdade aninhada seguem pendentes.
   `array_insert(array, pos, value)` agora tem UDF Rust local para índices
   positivos/negativos, padding com nulos, propagação de arrays/índices nulos e
   limite de tamanho Spark. A opção legada de índices negativos, coerções
   complexas e erros exatos continuam pendentes de auditoria diferencial.
   `arrays_overlap(a1, a2)` agora é calculada em Rust com coerção para tipo
   comum e a regra tri-valuada Spark: retorna verdadeiro ao achar elemento
   comum não nulo, falso quando não há correspondência sem incerteza e nulo
   quando arrays não vazios contêm nulos que impedem concluir a comparação.
   Coerções complexas, igualdade de estruturas aninhadas e mensagens de erro
   ainda precisam de auditoria diferencial.
   `array_join(array, delimiter[, nullReplacement])` usa um adaptador Rust sobre
   o kernel Arrow do DataFusion: array/delimitador nulos e substituição fornecida
   como NULL anulam a linha; sem substituição, elementos nulos são omitidos; com
   substituição não nula, elementos nulos recebem esse texto. Coerções de tipo,
   collation e metadata CHAR/VARCHAR ainda aguardam comparação diferencial.
   `get(array, index)` agora usa Rust com conversão de índice 0-based para o
   kernel Arrow `array_element`; índices negativos e fora dos limites retornam
   `NULL`, e entradas nulas continuam nulas. Overflow de coerção para INT e
   classes exatas de erro ainda precisam de comparação diferencial.
   `element_at` e `try_element_at` agora fazem extração Rust de arrays e mapas:
   arrays usam posições 1-based e negativas; índice zero falha e índice fora
   dos limites segue ANSI em `element_at`, enquanto `try_element_at` retorna
   NULL. Mapas retornam NULL para chaves ausentes. Mensagens/classes exatas de
   erro e coercões de chaves ainda precisam de comparação diferencial.
   `sort_array(array[, ascendingOrder])` traduz o booleano Spark para o kernel
   Arrow `array_sort`, com nulos primeiro em ordem crescente e por último em
   ordem decrescente; a opção precisa ser constante como no Spark. A opção
   `NULL` propaga `NULL`, conforme a nulabilidade de `SortArray` no Spark.
   Tipos não ordenáveis, coerções, diagnósticos e ordenação de payloads de NaN
   negativos seguem sob auditoria diferencial.
   `array_sort(array, comparator)` agora executa em Rust com lambda de dois
   argumentos, exige retorno `INT`, propaga capturas por linha e rejeita
   resultados nulos no SQL local e no Spark Connect. A ordenação estável por
   merge tem custo O(n log n); comparator define a posição de elementos nulos
   e o overload sem lambda mantém os nulos no fim como no Spark. A ordenação de
   NaN com payload negativo e a orderabilidade de tipos complexos ainda precisam
   de comparação diferencial.
   `array_position(array, element)` envolve o kernel Rust para propagar nulo
   quando o array ou elemento pesquisado é nulo, transformar “não encontrado”
   em `0`, retornar `LONG` assinado e converter o valor pesquisado para o tipo
   do elemento do array. Testes cobrem duplicatas, NULL, NaN e coerção
   INT→BIGINT; coerções de tipos complexos e diagnósticos ainda requerem
   auditoria diferencial.
   `array_distinct` usa o provider Rust do DataFusion com wrapper local que
   preserva o metadata do array e define a nulabilidade do resultado pela
   nulabilidade da entrada; o provider mantém a primeira ocorrência e um único
   elemento nulo. Tipos ordenáveis, valores aninhados e paridade diferencial
   ainda precisam de auditoria.
   `array_except(array1, array2)` também usa o provider Rust do DataFusion com
   wrapper local para propagar arrays nulos e derivar a nulabilidade de saída
   dos dois argumentos. O kernel mantém a ordem da primeira ocorrência no array
   esquerdo, elimina duplicatas, trata nulos/NaN e normaliza zeros flutuantes;
   coercões e comparações aninhadas ainda precisam de auditoria diferencial.
   `array_intersect(array1, array2)` usa wrapper Rust: o kernel DataFusion
   fornece a interseção e o wrapper remonta o resultado na ordem da primeira
   ocorrência no array esquerdo, como Spark. Nulabilidade do array e dos
   elementos segue os operandos; NaN e zero com sinal são normalizados. Tipos
   aninhados e erros exatos ainda exigem auditoria diferencial.
   `array_union(array1, array2)` usa wrapper Rust sobre o provider DataFusion;
   preserva a ordem da primeira ocorrência do array esquerdo seguida pelos
   valores novos do direito, remove duplicatas e normaliza NULL/NaN/zero com
   sinal. A nulabilidade do resultado combina ambos os arrays; coerções, tipos
   aninhados e erros exatos seguem em auditoria.
   `flatten(arrayOfArrays)` envolve o kernel Rust e propaga `NULL` quando
   qualquer array interno da linha é nulo, como no Spark; coerções e detalhes
   de erro ainda aguardam auditoria diferencial.
   `transform`, `filter` e `exists` agora resolvem funções de ordem superior
   nativas do DataFusion tanto no SQL quanto no Spark Connect; o Connect também
   traduz variáveis lambda em expressões Rust. As versões Rust agora aceitam
   tanto `(element) -> ...` quanto `(element, index) -> ...`; testes diferenciais
   ainda precisam cobrir precisão de erros, escopo lambda aninhado e tipos
   complexos, por isso as funções permanecem parciais.
   `forall` usa uma HOF nativa Rust dedicada, preserva a semântica tri-valuada
   de arrays vazios e resultados nulos, evita avaliar valores ocultos em linhas
   nulas e aceita lambda com índice. A auditoria diferencial de erros e casos
   de tipo permanece pendente.
   `map_filter(map, (key, value) -> predicate)` também é HOF Rust para SQL e
   Connect. A implementação filtra pares de chave/valor em Arrow, preserva
   ordem, mapas nulos e resultados nulos do predicado; a auditoria diferencial
   de mapas ordenados, tipos aninhados e erros ainda está pendente.
   `transform_values(map, (key, value) -> result)` agora executa a lambda em
   Rust e reconstrói mapas Arrow com o tipo de valor retornado, preservando
   chaves, ordem e mapas nulos. A comparação diferencial de tipos e erros
   continua pendente.
   `transform_keys(map, (key, value) -> result)` também executa em Rust,
   rejeita chaves nulas e aplica `spark.sql.mapKeyDedupPolicy` ao resultado
   duplicado (`EXCEPTION` ou `LAST_WIN`). Chaves semânticas complexas e erros
   ainda precisam de comparação diferencial com o Spark.
   `map_zip_with(left, right, (key, leftValue, rightValue) -> result)` agora
   une chaves em ordem estável, passa nulos tipados para o lado ausente e
   propaga mapa nulo. Coerções de chaves, entradas duplicadas e erros ainda
   precisam de auditoria diferencial.
   `zip_with(left, right, (x, y) -> result)` agora executa a lambda em Rust
   para SQL local e Connect, alinhando as posições e preenchendo com `NULL`
   quando um array é menor; arrays de entrada nulos produzem resultado nulo.
   A execução cobre `List`/`LargeList`; coerções, tipos de array restantes e
   diagnósticos exatos ainda precisam de auditoria diferencial.
   `aggregate` e seu alias `reduce` agora fazem o fold sequencial em Rust para
   SQL local e Connect, preservam arrays externos nulos e aceitam o lambda
   opcional `finish`; a tipagem da saída exige que o merge retorne o tipo do
   estado inicial. Coerções Catalyst, tipos aninhados e diagnósticos exatos
   continuam sob auditoria diferencial.
   `sequence(start, stop[, step])` agora gera sequências inclusivas de
   `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `DATE` e `TIMESTAMP` em Rust, com
   passos numéricos e intervalos Arrow ano-mês, dia-tempo e mês-dia-nanos,
   propagação de nulos e timezone de sessão. Timestamp de nanossegundos
   respeita `spark.sql.timestampNanosTypes.enabled`. Transições DST, precisão
   nanosegundo em operações de intervalo, limites e erros exatos ainda exigem
   auditoria diferencial; a função permanece parcial.
   `array_max` e `array_min` agora usam UDFs Rust próprias no SQL local e no
   Spark Connect, substituindo os providers DataFusion. Elas ignoram elementos
   nulos, retornam NULL para array nulo/vazio ou só com nulos e tratam NaN
   conforme a ordenação Spark para tipos ordenáveis pelo Arrow. Colações e tipos
   aninhados fora do suporte de ordenação Arrow ainda exigem auditoria.
   `arrays_zip(a1, a2, ...)` reutiliza o kernel Arrow do DataFusion com uma
   camada Rust que restaura a propagação de NULL por linha do Spark e agora usa
   uma regra de analisador para nomear campos de colunas e aliases com os
   nomes Spark, extrações `get_field` com chave string literal pelo nome do
   campo/chave e outras expressões com índices começando em zero; os structs
   de saída são não nulos como no Spark. Chaves de mapa dinâmicas e outras
   formas de extração ainda precisam de cobertura diferencial.
   `assert_true(condition[, message])` também é nativa no SQL e no Connect;
   retorna `NULL` quando todas as condições são verdadeiras e falha para
   condições falsas ou nulas, aceitando mensagens string escalares ou por linha.
   A mensagem padrão formatada pela expressão e a classe exata do erro Spark
   ainda diferem e mantêm a função classificada como parcial.
   `raise_error(message)` falha nativamente em Rust com a mensagem fornecida e
   retorna uma coluna `NULL` vazia para relações sem linhas. A classe Spark
   `USER_RAISED_EXCEPTION` é incluída na mensagem; a serialização estruturada
   do erro pelo Spark Connect permanece parcial.
   `typeof(expr)` converte tipos primitivos e compostos Arrow para strings DDL
   Spark no motor Rust, inclusive para colunas cujas linhas são nulas. Tipos
   Arrow sem equivalente Spark e detalhes de precisão/identificadores em DDL
   continuam parciais e precisam de comparação diferencial.
   `uuid()` SQL usa o gerador Rust v4 por linha do DataFusion. A API PySpark
   `uuid(seed)` continua parcial: o argumento de seed precisa reproduzir a
   sequência por partição de Spark antes de ser classificado como compatível.
   O construtor SQL `map(key, value, ...)` usa pares alternados como no Spark,
   com coerção para tipos comuns, rejeição de chaves nulas e a mesma política
   de duplicatas. A sintaxe literal `MAP { ... }` continua sendo tratada pelo
   parser Spark.
   As funções Spark 4.3 `to_base32` e `from_base32` também têm caminho Rust no
   SQL e no Connect, com RFC 4648, padding `=` e propagação de nulos; a
   comparação de entradas malformadas ainda requer validação diferencial.
   `jaro_winkler_similarity` foi adicionada como UDF Rust para SQL e Connect;
   a comparação usa unidades UTF-16 e a implementação Jaro-Winkler do crate
   `strsim`. A comparação diferencial com `ExpressionImplUtils` ainda está
   pendente.
   `is_valid_utf8` também está registrada pelo provedor Rust do Spark DataFusion
   para strings e bytes; retorna booleano e preserva nulos. `validate_utf8` e
   `try_validate_utf8` validam strings/bytes em Rust; a primeira retorna erro
   para UTF-8 inválido e a segunda retorna `NULL`. `make_valid_utf8` também usa
   o provedor Rust e substitui sequências inválidas por U+FFFD, mantendo os
   tipos UTF-8 largos e convertendo bytes para strings Arrow.
   `try_to_timestamp` agora usa o parser de timestamp nativo do DataFusion por
   linha, convertendo erros de parsing em `NULL` mesmo com ANSI ligado e
   traduzindo padrões Spark comuns para Chrono. Padrões restantes, timezone,
   coerções de entrada e precisão de timestamp ainda precisam de auditoria.
   `try_to_date` usa o parser nativo de datas, converte falhas de parsing em
   `NULL` e compartilha a tradução de padrões Spark comuns; outras coerções e
   padrões ainda precisam de auditoria.
   `to_date` agora traduz padrões Spark comuns e usa ANSI para decidir se erros
   de parsing são lançados ou convertidos em `NULL`; o restante dos padrões e
   tipos continua pendente de comparação.
   `try_to_time` usa o parser nativo de horários com o mesmo comportamento
   tolerante e conversão de padrões comuns; os detalhes restantes seguem na
   auditoria Spark.
   `to_time` também traduz padrões Spark comuns e preserva os erros do parser
   para valores ou padrões inválidos.
   `to_timestamp` agora usa conversão de padrões Spark e respeita ANSI para
   parsing inválido; timezone, coerções e precisão ainda precisam de auditoria.
   `to_timestamp_ltz` e `to_timestamp_ntz` também estão disponíveis em Rust;
   o primeiro usa o fuso da sessão e o segundo mantém o timestamp sem fuso.
   Conversões a partir de tipos timestamp com fusos explícitos e precisão ainda
   precisam de comparação.
   `make_timestamp_ntz` e `try_make_timestamp_ntz` agora aceitam tanto campos
   de data/hora quanto `DATE, TIME`, com aritmética nativa em Rust e precisão
   microsegundo. Precisão nanosegundo, coercões e os casos de borda de segundo
   bissexto ainda precisam de auditoria.
   `make_timestamp_ltz` e `try_make_timestamp_ltz` também constroem instantes
   com fuso da sessão ou fuso explícito, aceitando campos ou `DATE, TIME`. O
   provider LTZ captura o fuso da sessão ao ser registrado e retorna o tipo
   timestamp correto; mudanças de horário de verão, coercões e precisão ainda
   permanecem sob auditoria.
   `timestamp_micros`, `timestamp_millis` e `timestamp_seconds` convertem
   valores desde a época Unix para timestamps; `timestamp_nanos` preserva a
   unidade Arrow de nanossegundos e exige
   `spark.sql.timestampNanosTypes.enabled=true` na sessão. Coerções, tipo
   configurado e arredondamento ainda precisam de comparação diferencial.
   `unix_nanos` converte timestamps Arrow em nanossegundos para `DECIMAL(21,0)`
   e também exige `spark.sql.timestampNanosTypes.enabled=true`; tipos de entrada
   e bordas de precisão seguem sob auditoria.
   `make_ym_interval` cria intervalos ano-mês Arrow em Rust, aceita anos/meses
   opcionais e retorna nulo para overflow fora do modo ANSI; coerções e classes
   de erro ainda precisam de auditoria diferencial.
   `try_make_interval` usa o kernel Rust de intervalos do Spark DataFusion e
   retorna `NULL` em overflow, conforme a função tolerante do Spark 4.3.
   Conversões de segundos fracionários e erros de coerção ainda precisam de
   comparação diferencial.
   `time_bucket` usa Rust para intervalos positivos ano-mês ou dia-tempo e
   origem constante opcional, preservando o tipo do timestamp; a semântica de
   fusos e bordas de horário de verão ainda precisa de validação diferencial.
   `make_date` e `make_time` agora retornam `DATE` e `TIME` Arrow nativos;
   `make_date` segue o modo ANSI para campos inválidos e `make_time` sempre
   falha para horários inválidos. Precisão fracionária e coerções ainda precisam
   de comparação diferencial.
   `date_from_unix_date` converte dias desde a época Unix diretamente para
   `Date32`; conversão de inteiros fora do intervalo e coerções ainda precisam
   de auditoria.
   As conversões `time_from_micros/millis/seconds` e `time_to_micros/millis/seconds`
   usam `TIME` Arrow, validam os limites de um dia e retornam
   `DECIMAL(14,6)` em `time_to_seconds`; coerções, precisão nanosegundo e
   arredondamento decimal seguem sob auditoria.
   `time_trunc` trunca sem mudar o tipo Arrow de TIME; `time_diff` calcula
   diferença inteira nas unidades de tempo do Spark, com truncamento em direção
   a zero. Diferenças de borda e tipos seguem sob auditoria.
   `dayname` retorna abreviações inglesas de três letras para datas e timestamps;
   parsing de texto e conversão de timezone seguem sob auditoria.
   `year`, `month`, `day`/`dayofmonth`, `dayofweek`, `dayofyear`, `weekday`,
   `weekofyear` e `quarter` extraem campos de datas, timestamps e strings ISO;
   `dayofweek` usa domingo=1 e `weekday` usa segunda=0. Parsing, fusos e
   coerções continuam sob auditoria diferencial.
   `months_between` implementa a regra de dia correspondente/fim do mês,
   fração com mês de 31 dias e arredondamento padrão em oito casas; parsing,
   fuso e coerções ainda precisam de comparação diferencial.
   `date_format` traduz padrões Spark comuns e respeita a largura de frações
   de segundo (`S`); aceita DATE, TIMESTAMP, STRING e TIME (ancorado em
   1970-01-01 para campos de data). Tokens de fuso e padrões fora do subconjunto
   suportado continuam parciais.
   `from_unixtime` converte segundos Unix para texto no fuso da sessão e aceita
   padrão Spark opcional; tokens de fuso, precisão fracionária e coerções ainda
   precisam de auditoria diferencial.
   `unix_timestamp` e `to_unix_timestamp` convertem datas, timestamps e textos
   em segundos desde a época, aceitando um padrão Spark opcional. O analisador SQL
   baixa `unix_timestamp()` para `now()` no início da consulta; o provider tem um
   fallback de execução. PySpark, padrões de fuso, parsing e transições DST ainda
   precisam de auditoria diferencial.
   `convert_timezone` transforma timestamps sem fuso usando a zona de origem,
   a zona de destino e o fuso da sessão quando a origem é omitida. Retorna
   `TIMESTAMP_NTZ`; lacunas/sobreposições DST, precisão e coerções seguem sob
   comparação diferencial.
   `current_time`/`localtime`, `now`/`current_timestamp` e `localtimestamp`
   usam UDFs Rust avaliadas no início da consulta. Aceitam precisão constante,
   inclusive nanossegundos quando habilitados, e respeitam o fuso da sessão e
   `spark.sql.timestampType` quando aplicável. Precisão dinâmica e semântica
   diferencial de bordas de fuso, tipos e precisão ainda estão sob auditoria.
   `curdate` baixa para `current_date` estável do DataFusion e
   `current_timezone` retorna o fuso da sessão.
   `make_timestamp` e `try_make_timestamp` aceitam `DATE`, `TIME` e campos
   numéricos com fuso opcional; o resultado LTZ/NTZ segue
   `spark.sql.timestampType` (LTZ por padrão). O timezone em NTZ, transições de
   horário de verão, coercões e precisão ainda precisam de auditoria.
   `regexp_substr` foi implementada com `fancy-regex` em Rust para cobrir
   lookaround e backreferences comuns às expressões Java; ainda falta verificar
   todo o dialeto Java e as classes de erro Spark.
   `regexp_extract_all` usa o mesmo motor Rust, oferece o grupo padrão 1 ou um
   índice explícito, retorna arrays vazios sem correspondências e preserva
   linhas nulas; diferenças restantes de regex/erros seguem pendentes.
   `regexp_extract` e `regexp_count` também usam `fancy-regex`; a extração
   retorna string vazia quando não há captura e a contagem segue as ocorrências
   não sobrepostas do matcher.
   `regexp_instr` usa `fancy-regex` e retorna posição 1-based por code point
   Unicode (incluindo caracteres suplementares), zero quando não há
   correspondência e aceita índice de grupo para PySpark. Isso segue a correção
   SPARK-57932 do Spark 4.3; o dialeto Java, coerções de grupo e classes de erro
   ainda precisam de auditoria.
   `regexp_replace` também usa `fancy-regex`, aceita posição inicial 1-based por
   code point Unicode (incluindo emojis suplementares, corrigindo a contagem
   antiga por unidade UTF-16) e expande grupos numéricos/nomeados; o dialeto Java,
   replacement groups e classes de erro ainda precisam de auditoria.
   `regexp_like`, `regexp` e `rlike` agora compartilham o predicado Rust com
   suporte a nulos e aliases SQL/Connect; o operador binário SQL `RLIKE` também
   é reescrito pelo analisador para esse predicado. A validação diferencial do
   parser e dos padrões Java continua pendente.
   `split(str, regex[, limit])` usa `fancy-regex` no SQL local e Connect. O
   limite padrão é `-1`; limite positivo controla o máximo de partes e limite
   zero remove strings finais vazias, enquanto valores negativos as preservam.
   Entradas nulas propagam `NULL`. Diferenças do dialeto Java, collations Spark,
   `spark.sql.legacy.truncateForEmptyRegexSplit` e diagnósticos exatos seguem
   pendentes.
   `count_if(predicate)` está implementada como UDAF Rust com estado parcial
   combinável, suporte a grupos e retração de janelas limitadas; conta apenas
   `TRUE`, ignorando `FALSE` e `NULL`.
   Os aliases Spark `any`/`some` para `bool_or` e `every` para `bool_and` usam
   os agregados nativos do DataFusion e estão expostos no SQL e no Connect.
4. **Distribuído:** coordinator, workers, scheduler e shuffle em protocolo
   aberto; medir falhas e recuperação antes de prometer paridade.
5. **Conectores e streaming:** fontes/sinks Rust, catálogo, checkpoints e
   estado.
6. **APIs e RDD nativos:** API RDD local em `engine-rdd` inclui transformações,
   operações por chave e junções com partições configuráveis, particionadores
   Rust customizados em `partitionBy`, agregações por chave, `cogroup` e
   junções, `group_with_many` agrupa várias fontes com o mesmo tipo Rust de
   valor e mantém os valores separados por origem, `zipPartitions` sem exigir
   igual número de elementos por partição,
   hash de chaves primitivas compatível com Spark, `filter` lazy que preserva partições e ordem local (comparado em [rdd-filter-2026-12-22.md](pt/rdd-filter-2026-12-22.md)), `flatMap` lazy que mantém duplicatas, ordem e limites de partição (comparado em [rdd-flat-map-2026-12-22.md](pt/rdd-flat-map-2026-12-22.md)), ordenação por faixa
   com partições configuráveis, filtros por faixa, amostragem comum/estratificada
   (`sampleByKeyExact` incluído), amostra de tamanho fixo, união/interseção/subtração,
   coalescência, `collect` em ordem de partição e fatiamento `parallelize` com
   limites Spark `floor(i * N / P)` (comparados com Spark 4.3.0 em
   [rdd-collect-order-2026-12-22.md](pt/rdd-collect-order-2026-12-22.md)),
   ações, cache/unpersist e `getStorageLevel` local
   (`None`/`MEMORY_ONLY`), `localCheckpoint` como snapshot em memória do processo, `isCheckpointed` e
   `getCheckpointFile` para estado local, ações `countApprox`,
   `sumApprox` e `meanApprox` locais com `BoundedDouble`, timeout e intervalos
   Poisson/t/normal aproximados em Rust, `reduceByKeyLocally`, agregações em
   árvore, estatísticas, histogramas para primitivos inteiros e ponto flutuante
   (`histogram` e `histogram_by_buckets`) e `countApproxDistinct` com
   resumo HyperLogLog Rust (estimador e hash ainda pendentes de comparação com
   HyperLogLogPlus do Spark), escrita local de texto e
   `NativeSession::read_rdd` transforma partições RDD em DataFrame com encoder
   Arrow explícito; `read_rdd_inferred` infere escalares e tuplas primitivas.
   `sampleRatio` e inferência de objetos Python ainda faltam. `pipe(command)`
   tem um processo por partição, env opcional e verificação de
   código de saída configurável, usando linhas UTF-8 em stdin/stdout;
   RDDs também têm IDs e nomes locais; `toDebugString` apresenta o ID, nome e
   contagem de partições, mas ainda não mostra a cadeia completa de dependências;
   faltam codecs/URIs Hadoop, scheduler distribuído
   e shuffle Rust. `cleanShuffleDependencies` tem um no-op local documentado:
   este executor não grava arquivos de shuffle, enquanto as closures da linhagem
   precisam continuar disponíveis para recalcular partições. O inventário
   separado da API PySpark `RDD` lista 106 métodos: 39 operações locais ainda
   não tiveram semântica Spark verificada, 15 têm auditoria parcial pendente,
   45 têm testes focados de subconjuntos e 7 dependem de runtime ausente ou ainda
   não têm suporte nativo. Portanto, RDD local ainda
   não fechou paridade completa com `pyspark.RDD`.
   As ações `take_ordered_by` e `top_by` aceitam seletores de chave Rust,
   ordenando registros sem exigir que o registro inteiro implemente `Ord`; o
   heap local mantém apenas os `k` melhores candidatos. A variante segue a
   semântica de chave ascendente/descendente da [API PySpark RDD 4.3.0](https://spark.apache.org/docs/4.3.0/api/python/reference/api/pyspark.RDD.html).
   `saveAsSequenceFile` grava SequenceFile V6 sem compressão para Writable
   suportados no filesystem local; codecs Hadoop e outros filesystems seguem
   pendentes. `coalesce_with_shuffle` também expõe a opção `shuffle` de RDD:
   sem shuffle agrupa partições adjacentes; com shuffle redistribui em round-robin
   e mantém a contagem solicitada, inclusive acima da contagem original. A
   ordenação determinística local não reproduz a ordem dependente do scheduler
   Spark.
   `count_approx` e `mean_approx` agora deixam de iniciar partições ainda
   enfileiradas quando o prazo expira; uma partição que já começou não pode ser
   interrompida com segurança no executor local. Estimativas parciais e
   intervalos de confiança continuam pendentes de comparação diferencial.
   Auditoria de fonte de `sample`/`sampleByKey`/`sampleByKeyExact` contra Spark
   4.3.0 confirmou a estrutura de RNG, gap sampling, caminho Commons Math e as
   passagens com waitlist do algoritmo exact; `sample` também foi ajustado para
   aceitar a tolerância `1e-6` documentada nos samplers Spark. `sampleByKeyExact`
   agora segue a validação Spark de frações não negativas e aceita frações acima
   de um; sem reposição limita a seleção a todos os elementos disponíveis na
   chave, e com reposição produz `ceil(contagem * fração)` cópias por chave.
   Sem reposição, `sampleByKeyExact` usa um valor de `XORShiftRandom` por linha,
   com seed `seed + partition`, e seleciona as menores prioridades dentro de
   cada chave, reproduzindo o resultado pelo replay das prioridades locais. Com
   reposição, `sampleByKeyExact` agora conta por chave, calcula PoissonBounds,
   agrega aceitações e waitlists por partição, encontra o threshold por chave e
   repete o fluxo para materializar as cópias. Uniformes usam XORShift separado;
   distribuições Poisson do Commons Math são cacheadas por média e reseedadas
   com a seed da partição, conforme `RandomDataGenerator` do Spark. O estado
   local limita linhas, waitlist e cópias de saída a 5 milhões. As três APIs
   seguem parciais até comparação runtime diferencial e execução distribuída.
   Referências oficiais: [PairRDDFunctions.scala](https://github.com/apache/spark/blob/v4.3.0/core/src/main/scala/org/apache/spark/rdd/PairRDDFunctions.scala)
   e [StratifiedSamplingUtils.scala](https://github.com/apache/spark/blob/v4.3.0/core/src/main/scala/org/apache/spark/util/random/StratifiedSamplingUtils.scala).
   `saveAsPickleFile` grava SequenceFile V6 com lotes de valores Pickle protocol
   3 e serialização de objetos Java compatível, tudo implementado em Rust; exige
   `Serialize` e ainda difere dos bytes produzidos pelo CPython e de objetos
   Python arbitrários.
   `checkpoint_to(path)` também cria checkpoints confiáveis em formato Rust
   serde/bincode; a API PySpark sem argumento, ligada ao SparkContext, permanece
   pendente.
   `RDD.barrier().mapPartitions(...)` e `BarrierTaskContext` agora oferecem
   sincronização e `allGather` entre partições no executor local concorrente;
   falhas quebram a barreira. Coordenação entre workers distribuídos ainda
   depende do scheduler Rust pendente.
   PySpark via Spark Connect e workers Python sem JVM fazem parte do escopo ativo: o motor executa os planos e funções suportadas em Rust, enquanto callbacks Python usam o worker local documentado em [`python-udf-runtime.md`](python-udf-runtime.md). A superfície PySpark/Connect e a paridade de workers ainda estão parciais; SDK Rust e RDD WASM ficam como extensões posteriores.
   Ver [`pyspark_rdd_api.csv`](../compat/spark-4.3.0/pyspark_rdd_api.csv).
7. **ML/Graph nativos e fechamento de compatibilidade:** implementar os
   recursos possíveis em Rust e manter matriz de recursos e comparações com
   Spark quando houver ambiente apropriado. O inventário inicial contém 141
   recursos MLlib/GraphX em [`spark_ml_graph_api.csv`](../compat/spark-4.3.0/spark_ml_graph_api.csv).
   Existem núcleos locais Rust para vetores, imputação, escala, binarização,
   tokenização, indexação de strings, CountVectorizer, HashingTF, FeatureHasher, IDF, OneHotEncoder,
   DCT, PolynomialExpansion, RobustScaler, VectorAssembler, VectorSizeHint, VectorSlicer, VectorIndexer, Bucketizer, QuantileDiscretizer, PCA, VarianceThresholdSelector, Interaction, ChiSqSelector e UnivariateFeatureSelector;
   ainda faltam APIs DataFrame,
   metadados Arrow completos, persistência e grande parte dos estimadores/transformers Spark.
8. **Plugin JVM (somente depois do escopo Rust):** integrar o motor ao sidecar
   para recursos que realmente exijam Java/Scala ou JAR sem alternativa nativa.

Cada etapa deve manter um caminho de execução sem JVM. Recursos possíveis com
protocolos abertos e código nativo são implementados no motor Rust. Somente
operações que exigem bytecode Java/Scala ou JARs sem substituto nativo ficam
opt-in e isoladas no sidecar. Ausência de implementação Rust não autoriza
fallback para JVM.

## Trabalho em andamento: Spark Connect nativo

`proto/spark/connect` agora contém os contratos oficiais, sem alterações, da
tag Spark 4.3.0. `engine-connect` gera os tipos/stubs de cliente e servidor e
já expõe uma sessão Rust que traduz consultas SQL e relações de leitura de
tabela/arquivo, LocalRelation Arrow, `range`, projeção, `withColumn`,
renomeação/remoção de colunas, filtro, ordenação, limite, offset, distinct,
`dropDuplicates` por subset, agregação, joins, operações de conjunto,
`unpivot`/`melt`, `na.fill`/`na.drop`/
`na.replace`, `sample`, `to(schema)`, `tail()` e `show()` para `engine-sql`,
serializando os resultados como Arrow IPC streaming.
`unionByName` preenche colunas ausentes com `NULL` quando solicitado e valida
schemas iguais quando a opção não está habilitada.
`equal_null` também é traduzida no Connect para o operador nativo null-safe do
DataFusion, retornando sempre booleano não nulo; falta validar a matriz de tipos
comparáveis e casos de erro contra Spark 4.3.
`ilike` aceita padrão com comparação sem distinção de maiúsculas/minúsculas e
escape opcional literal de um caractere; escapes dinâmicos ainda não são
representados pela expressão `LIKE` do backend.
`zeroifnull` e `nullifzero` reutilizam as UDFs nativas tipadas da sessão SQL e
agora também são emitidas pelo Connect.
`ifnull(expr1, expr2)` tem UDF Rust de aridade fixa: seleciona o primeiro valor
não nulo, deriva um tipo comum, declara nulidade somente quando ambos os
argumentos são anuláveis e informa o planner sobre o short-circuit do fallback.
Coerções complexas e diagnósticos ainda aguardam auditoria diferencial.
`AnalyzePlan` atende `sameSemantics` e `semanticHash` com igualdade/hash
estruturais dos planos lógicos DataFusion resolvidos. A rota não implementa a
canonicalização de planos Catalyst: planos equivalentes com formas diferentes
podem ser considerados diferentes, e o valor do hash não coincide com o hash
semântico do Spark.
`AnalyzePlan` também aceita `Persist`, `Unpersist` e `GetStorageLevel` para
relações Connect: o plano é localizado por igualdade estrutural protobuf, o cache
Arrow é criado na primeira execução e compartilhado pela sessão. O cache é
local em memória; gerência de armazenamento/disco, replicação e canonicalização
Catalyst permanecem pendentes.
O comando Spark Connect `localCheckpoint` também retorna uma referência remota
e reutiliza essa cache Arrow para truncar o plano na sessão local. O modo
eager=false materializa na primeira leitura. `checkpoint` confiável continua
dependente de um diretório durável configurado e não é aceito pelo motor ainda.
Chamadas Connect sem tradução especial consultam o registro da sessão Rust e
constroem expressões para UDFs escalares ou agregadas nativas; `DISTINCT`
genérico é aplicado quando o nome resolve para uma agregação registrada. Isso
amplia a cobertura para funções já presentes no catálogo, sem declarar paridade
Spark para assinaturas ainda não auditadas; funções ausentes do registro seguem
como erro explícito e não fazem fallback para JVM.
`withColumns` monta uma projeção única para que cada expressão veja somente a
relação de entrada, mantendo colunas substituídas nas posições originais.
`DataFrame.selectExpr` agora trata `ExpressionString` do Connect por meio do
parser SQL DataFusion vinculado ao schema da relação, e converte literais
inteiros não sufixados dentro da faixa de INT para a tipagem Spark. O teste cobre
alias aritmético e `CAST(NULL AS INT)`; Dialeto Spark completo e diagnósticos
ainda são parciais.
`StatDescribe` produz `count`, `mean`, `stddev`, `min` e `max` com agregações
lazy nativas em Rust. `StatSummary` preserva os rótulos solicitados, limita as
colunas a tipos numéricos/textuais e faz cast tolerante de texto para as
métricas numéricas. Seus percentis ainda usam o algoritmo aproximado do
DataFusion, pendente de alinhamento com o resumo Greenwald-Khanna do Spark.
Agregações SQL e Connect `count(DISTINCT ...)`, incluindo múltiplas expressões,
`sum(DISTINCT ...)`, `avg(DISTINCT ...)`, `min(DISTINCT ...)` e
`max(DISTINCT ...)` são traduzidas para agregadores nativos. Argumentos com
mapas são ordenados por chave recursivamente em structs e arrays antes da
agregação distinta por uma regra do analisador Rust, seguindo a normalização do
Spark 4.3.
`StatCov` e `StatCorr` usam agregadores nativos de covariância amostral e
correlação de Pearson, preenchendo nulos com zero conforme a API estatística
Spark; resultados indefinidos retornam zero para covariância e NaN para
correlação. `StatCorr` também valida o método com a grafia exata `pearson`, como
Spark 4.3; `PEARSON` e outras variações de caixa falham explicitamente.
`StatApproxQuantile` retorna a matriz de arrays esperada pelo Connect e usa
resumo Greenwald-Khanna com os parâmetros de erro e regras de consulta do Spark
4.3. A execução ainda coleta a relação localmente; a combinação de resumos entre
partições será necessária quando o motor distribuído nativo estiver pronto.
`StatSummary` executa `DataFrame.summary()` em agregações Rust lazy. `StatSampleBy`
agora aplica frações por valor da coluna com semente por partição e preserva a
partição Arrow; coerções de estratos, fluxo de sementes e casos de borda ainda
precisam de comparação diferencial com Spark.
`StatCrosstab` agora monta a tabela de contingência no motor Rust e converte
valores das duas colunas para nomes/valores string, converte nulos em `null`,
remove crases dos valores pivotados e retorna contagens `BIGINT`; o limite
padrão de 10.000 colunas também é aplicado. A equivalência de casts, collation
e limite configurável segue pendente. As relações `Aggregate` Connect agora
traduzem `ROLLUP`, `CUBE` e `GROUPING_SETS` para expressões de agrupamento do
DataFusion. `PIVOT` Connect agora expande cada valor em agregações filtradas
nativas; valores explícitos mantêm a ordem solicitada e a forma sem valores
coleta os distintos localmente em ordem, com limite padrão de 10.000. A opção
`spark.sql.pivotMaxValues` pode ser configurada por sessão e limita apenas a
forma sem valores explícitos; coerções, nomes exatos de colunas e execução
distribuída ainda precisam de paridade.
`grouping_id()` é resolvido no
analisador Rust a partir do bitmap interno de grouping sets, incluindo chamadas
sem argumentos (todas as colunas de agrupamento) e seleção ordenada de
argumentos. `grouping()` usa a regra nativa do DataFusion. Ambos continuam
pendentes de comparação diferencial com Spark, inclusive mensagens de erro e
cantos de resolução SQL.
`StatFreqItems` também executa em Rust o contador frequente Karp-Schenker-
Papadimitriou do Spark: capacidade `floor(1 / support)`, suporte padrão de 1%,
valores nulos contados e arrays de saída preservando o tipo de cada coluna. A
ordem de candidatos não é contratual, e redução distribuída dos resumos ainda
depende do scheduler nativo.
O comando Connect `CreateDataFrameViewCommand` cria e substitui views temporárias
locais com `ViewTable`, preservando o plano lógico para execução sob demanda, e
completa o stream sem lote relacional, conforme o caminho de comandos Spark
4.3. Views temporárias globais seguem sem suporte porque cada sessão nativa tem
catálogo isolado; SQL de erro e resolução de identificadores ainda precisam de
comparação diferencial.
`WriteOperation` Connect já grava relações em caminhos locais com Parquet, CSV
ou JSON, usando os modos append, overwrite, error-if-exists e ignore e aceitando
colunas de partição/ordenação. Destinos de tabela, URIs remotas, opções
específicas do writer, bucketing e clustering continuam sem suporte; overwrite
remove o destino existente antes de iniciar a escrita, portanto uma falha pode
deixar o destino incompleto.
`na.drop` já aplica qualquer limite `min_non_nulls`; `na.replace` trabalha com
substituições tipadas, incluindo nulos, sem materializar o plano. `sample` usa
XORShift para amostragem sem reposição e para gap sampling; o caminho Poisson
acima de 0,4 e `sample_by_key` agora usam uma implementação Rust de WELL19937c
e da distribuição Poisson do Commons Math 3.6.1. A comparação diferencial de
sequências e casos de borda ainda está pendente.
`sample` e `tail()` materializam localmente a relação de entrada. O servidor
gRPC atende execução de planos, análise de schema, `treeString()`, `explain()`
simple/extended, parsing de DDL, conversão JSON para DDL, sessões e parte da
configuração. Todos os 11 RPCs do protocolo que recebem
`client_observed_server_side_session_id` agora validam o ID e retornam
`FAILED_PRECONDITION` quando o cliente apresenta uma sessão de servidor
obsoleta. `AnalyzePlan.InputFiles` lista e ordena arquivos em diretórios locais
das relações conhecidas; URIs remotas e globs ainda não são expandidos. Ainda
faltam outros modos de análise e RPCs, além do mapeamento
das operações DataFrame/SQL restantes, sem usar JVM. O codec de tipos Connect
também preserva `TIME` com precisão subsegundo/nanos e os três tipos de
intervalo Spark suportados pelo Arrow.

`to(schema)` reordena colunas, aplica casts nativos, rejeita conversões de campo
nullable para non-nullable e preserva metadados Connect no schema de saída.
Quando o schema destino é nullable e a entrada não é, a projeção mantém o valor
e alarga a nullability declarada no plano Arrow.
Os casts Connect que chegam com tipo em texto, inclusive tipos aninhados aceitos
pelo parser Spark DDL nativo, também são traduzidos sem JVM.
`DataFrame.colRegex` expande `UnresolvedRegex` contra os nomes dos campos no
projetor Connect, em ordem de schema, respeitando `spark.sql.caseSensitive`. Qualificadores e
classes exatas de erro ainda precisam de auditoria.
`DataFrame.withMetadata` também envia metadados de alias em JSON para
`FieldMetadata` Arrow na projeção; a substituição e serialização exatas dos
metadados Spark ainda estão sob auditoria.

`Repartition`, `RepartitionByExpression` e `Hint` também atravessam o caminho
nativo. `Repartition` com `shuffle=false` agora combina partições Arrow adjacentes
e limita a saída à contagem solicitada; o balanceamento do coalescer Spark,
reparticionamento com shuffle, `RepartitionByExpression` e efeitos de hints
ainda dependem do scheduler distribuído.
`DataFrame.transpose()` agora usa a relação Connect `Transpose` e executa em
Rust: escolhe a primeira coluna como índice por padrão, remove chaves nulas,
ordena os valores distintos como colunas e transforma os nomes de coluna em
linhas sob `key`. A coleta é local; valores duplicados do índice usam o primeiro
registro encontrado; a coleta usa `spark.sql.transposeMaxValues` (padrão 500).
Coerções/nomeação e índices duplicados ainda precisam de comparação Spark.
`Zip` combina colunas por partição depois de verificar que os planos de entrada
são iguais ao remover projeções externas e que as contagens de partições e
linhas coincidem. Ainda usa igualdade estrutural do protobuf em vez da
canonicalização Catalyst e não iguala layouts alternativos de lotes Arrow.

Nos readers CSV e JSON Connect, `inferSchema`, `multiLine` e schemas Spark em
JSON ou DDL são traduzidos para opções nativas; Parquet e Avro aceitam schema
explícito. O CSV também aplica `header`, separador, quote, escape, comment,
`lineSep`, `nullValue` e UTF-8. Opções não mapeadas retornam erro explícito;
tipos complexos ainda dependem dos limites dos leitores Arrow/DataFusion.
`NativeSession::read_text` e a relação de leitura Spark Connect agora leem
arquivos UTF-8 locais como uma linha por registro no schema Spark
`value: STRING`, incluindo delimitadores LF, CRLF e CR. Diretórios incluem
arquivos regulares visíveis recursivamente nos diretórios; múltiplos caminhos
são unidos. `wholetext=true` também emite uma linha com o conteúdo integral por
arquivo (incluindo terminadores e strings vazias), limitado a 10.000 arquivos,
64 MiB por arquivo e 256 MiB no total. Globs, schemas explícitos e demais
opções de arquivo ainda não estão suportados.
`DataFrameWriter.text` também grava em Rust uma coluna string UTF-8 em um
diretório local, com um arquivo `part` e `_SUCCESS`, validando o schema e
encaminhando `lineSep` pelo Spark Connect. A saída aceita `append` e compressão
gzip em Rust. Outros codecs, layouts particionados e nomes/committer idênticos
aos de Spark ainda não estão implementados.

`NativeSession::read_orc` lê arquivos ORC locais sem JVM usando `orc-rust 0.9`;
`read_orc_with_columns` aplica projeção top-level no decoder. O crate ORC usa
Arrow 59, então cada lote passa por Arrow IPC para a versão Arrow 60 do
DataFusion, sem materializar o arquivo intermediário inteiro. Leitura ainda
registra os lotes em uma tabela em memória; Spark Connect lê ORC local por
`Read::DataSource` e aplica schema explícito por nome de campo, reordenando e
convertendo os tipos solicitados e preenchendo campos ausentes com `NULL`
tipado. `mergeSchema=true`, opções ORC adicionais e filesystems remotos
permanecem pendentes.
`NativeQuery::write_orc` agora grava um único arquivo ORC local via `orc-rust`,
com a ponte Arrow 60→59 por IPC lote a lote. O writer não oferece configuração
de compressão nesta API e suporta apenas boolean, inteiros signed, float/double,
date32, string/binary e timestamps sem timezone ou UTC. Tipos aninhados,
decimal, codecs e partições continuam pendentes; a coleta atual materializa os
lotes antes de iniciar a gravação. Spark Connect grava em um diretório local
com um `part-*.orc` e `_SUCCESS` e aplica modos locais `append`, `overwrite`,
`error` e `ignore`; `partitionBy`, `sortBy` e opções de ORC ainda não são
suportados.

`CheckpointCommand` confiável (`local=false`) grava lotes como arquivo Arrow IPC
durável em diretório local configurado por `SPARK_RUST_CHECKPOINT_DIR` ou pela
API host `ConnectSession::set_checkpoint_directory`. A relação remota retornada
passa a ler o snapshot salvo, sem reexecutar a linhagem original. Com `eager=false`,
a gravação ocorre na primeira ação sobre a relação. Filesystems remotos e
reattach do identificador da relação após reinício do servidor não são suportados;
o formato IPC é nativo e não reproduz o layout interno do Spark.

Spark Connect `LateralJoin` aceita right inputs independentes do tipo `Read`,
`LocalRelation` ou `Range`, inclusive sob `SubqueryAlias`, com tipos inner,
left e cross e condição opcional. O caso correlacionado do Spark ainda exige
resolver `plan_id`/`WithRelations` e construir um `LateralSubquery` DataFusion;
planos correlacionados são rejeitados explicitamente, sem serem tratados como
joins comuns.

## MLlib e GraphX

O crate `engine-ml` inicia o suporte nativo a `spark.ml.linalg.Vector`:
representa vetores densos/esparsos, impede construir payload esparso inválido,
fornece acesso por índice, conversões densa/esparsa, contagens de não zeros e
valores armazenados, norma p, produto escalar e distância quadrática.
`VectorUdtValue` converte o payload lógico de quatro campos do `VectorUDT`
Spark. Ainda faltam integração Arrow/DataFrame, formatos de persistência Spark,
matrizes, transformadores/estimadores e comparação diferencial de todas as
bordas.
O `engine-ml` agora também treina um núcleo local KMeans com inicialização
KMeans++ determinística por seed, critério de movimento máximo dos centros,
tratamento estável de clusters vazios e predição pelo centro mais próximo. Isso
permite executar o algoritmo sem JVM em vetores Rust, mas ainda não implementa
`KMeans` Estimator/Model sobre DataFrame, parâmetros Spark, KMeans||, persistência
de modelo ou paridade numérica diferencial.
`BisectingKMeans` agora também tem um núcleo local em Rust: aceita vetores
densos/esparsos, `k`, `maxIter`, `seed`, `minDivisibleClusterSize` e distância
Euclidiana ou cosseno; retorna centros, atribuições, predições e custo. O ajuste
é limitado a 50 mil linhas, 256 dimensões, 512 clusters e 100 iterações por
cisão para manter cargas locais previsíveis. A seleção de folhas e o two-means
por cisão são aproximações determinísticas: execução distribuída por nível,
inicialização/tie-breaking e semântica numérica do MLlib, pesos, API
Estimator/Model DataFrame/PySpark, summary e persistência ainda precisam ser
portados e comparados com Spark 4.3.0. Referência auditada:
[BisectingKMeans.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/clustering/BisectingKMeans.scala).
O `engine-ml` também oferece Naive Bayes multinomial local para vetores densos e
esparsos: calcula priors e probabilidades por feature com suavização aditiva,
prediz labels por scores logarítmicos e disponibiliza probabilidades
normalizadas. A API Estimator/Model DataFrame, pesos de amostra, variantes
Bernoulli/Complement, persistência Spark e comparação numérica diferencial
ainda faltam.
O `engine-ml` também tem um núcleo local MinMaxScaler: ajusta mínimos e máximos
por dimensão em vetores `MlVector` densos ou esparsos e transforma entradas
para uma faixa finita configurável. Features constantes são mapeadas ao ponto
médio da faixa, conforme a fórmula documentada pelo Spark. Esse algoritmo Rust
local não é o Estimator/Model DataFrame do Spark; integração DataFrame/Arrow,
parâmetros Spark, persistência e paridade diferencial ainda faltam.
`StandardScaler` agora tem um núcleo local Rust sobre `MlVector`, com defaults
Spark `withMean=false` e `withStd=true`, estatísticas incrementais de média e
desvio padrão amostral. Sem centralização, mantém vetores esparsos; com
centralização, emite vetores densos. A API Estimator/Model DataFrame, parâmetros
Spark, persistência e comparação diferencial ainda faltam.

`PCA` agora treina localmente sobre vetores densos/esparsos com covariância
amostral centralizada e extrator de autovetores Jacobi limitado a 128 features.
O modelo projeta o vetor original com os componentes principais e expõe a
variância explicada, como `PCAModel`; SVD distribuído, DataFrame, persistência e
paridade numérica/signos com Breeze seguem pendentes.

`VectorIndexer` e `VectorIndexerModel` agora têm núcleo local para vetores
densos/esparsos. Features com até `maxCategories` valores distintos são
categóricas; zero recebe índice 0 e os demais valores seguem ordem numérica.
Features contínuas passam sem alteração. Valores categóricos não vistos usam
`handleInvalid=error/skip/keep`; zeros implícitos esparsos continuam zero no
transform, como no caminho esparso Spark. Metadata VectorUDT, DataFrame,
persistência e diagnósticos exatos continuam pendentes.

`Imputer` também tem um núcleo local Rust por coordenada de `MlVector`, com
estratégias `mean`, `median` e `mode`, marcador configurável, seleção do menor
valor em empate de modo, erro para coordenadas totalmente missing e preservação
de vetores densos/esparsos na transformação. No ajuste, todos os NaNs são
filtrados para calcular os surrogates; na transformação, somente o marcador
configurado é substituído, então NaNs permanecem quando `missingValue` é finito.
O Spark `Imputer` opera em colunas numéricas escalares; esse núcleo usa vetores
como matriz local de features. A integração DataFrame/Estimator/Model,
nulabilidade de colunas, persistência e quantil aproximado distribuído ainda
faltam.

`MaxAbsScaler` e `MaxAbsScalerModel` agora também têm um núcleo Rust local.
O ajuste calcula `max(abs(min), abs(max))` por coordenada segundo o sumarizador
Spark, e a transformação preserva a representação esparsa e não centraliza os
dados; features totalmente zero usam escala unitária. `inputCol`/`outputCol`
podem ser configurados e validados contra nomes de colunas vetoriais. Ainda
faltam o Estimator/Model DataFrame completo, validação de `StructType`,
metadados, persistência Spark e comparação numérica diferencial.

`Normalizer` agora fornece transformação local de vetores densos e esparsos
com `p=2` por padrão, `p>=1`, p finito ou infinito positivo. Segue a ordem de
acumulação de Spark para L1/L2, a regra de norma zero (retorna o vetor original)
e preserva a esparsidade. A API Transformer DataFrame, VectorUDT/metadata e
persistência Spark seguem pendentes.

`ElementwiseProduct` agora oferece um núcleo local para vetores densos e
esparsos, exige `scalingVec`, valida dimensões e preserva os índices esparsos
armazenados mesmo quando o produto é zero ou NaN. A configuração local valida
`inputCol`/`outputCol` e expõe o tamanho de feature que Spark grava nos
metadados de saída; integração DataFrame/VectorUDT, metadados completos,
parâmetros e persistência Spark seguem pendentes.

`Binarizer` agora tem núcleo local para valores escalares e vetores: threshold
default zero, comparação estrita `>`, NaN escalar para zero e tratamento de
zeros implícitos quando o threshold vetorial é negativo. A transformação de
vetor usa a estratégia esparsa de Spark para thresholds não negativos e a
compressão baseada em densidade para thresholds negativos. API DataFrame,
parâmetros multi-coluna, VectorUDT/metadata e persistência seguem pendentes.

`Tokenizer`, `RegexTokenizer`, `NGram` e `StopWordsRemover` agora têm núcleos
locais em `engine-ml`. O StopWordsRemover inclui as 14 listas nomeadas de
Spark 4.3.0 como recursos UTF-8 locais, permite selecionar idioma ou lista
customizada, preserva tokens nulos e propaga array nulo. O matching ignora
maiúsculas com lowercase Unicode, aceita locale explícito e trata as regras de
`I` turco/azerbaijano; demais particularidades da base de locales JVM,
integração DataFrame/multi-coluna, metadados e persistência continuam pendentes.
Fontes: [Tokenizer/NGram/RegexTokenizer Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/feature/Tokenizer.scala), [StopWordsRemover Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/feature/StopWordsRemover.scala) e [recursos Snowball do Spark 4.3.0](https://github.com/apache/spark/tree/v4.3.0/mllib/src/main/resources/org/apache/spark/ml/feature/stopwords).

As sete funções SQL de vetores Spark agora estão registradas em Rust: cinco
escalares (`vector_cosine_similarity`, `vector_inner_product`,
`vector_l2_distance`, `vector_norm`, `vector_normalize`) e duas agregações
(`vector_avg`, `vector_sum`). As escalares respeitam `ARRAY<FLOAT>`, vetores de
dimensão igual, nulos em elementos, graus de norma 1/2/infinito, saída nula para
normalização de vetor zero e acumulação intermediária em precisão dupla onde o
Spark também usa doubles. As agregações ignoram arrays ou elementos nulos e
combinam vetores por dimensão, usando a mesma atualização single-precision do
Spark. Spark Connect agora traduz as sete funções para esses mesmos UDFs/UDAFs
Rust; isso cobre a construção da expressão no servidor, enquanto o wrapper de
cliente Python e a comparação diferencial de arredondamento, mensagens de erro
e casos de execução distribuída continuam pendentes.
Fonte de semântica: [referência oficial de funções vetoriais Spark 4.3.0](https://spark.apache.org/docs/4.3.0/api/sql/vector-functions/).


## String SQL: `mask`

O motor Rust registra `mask(input[, upperChar, lowerChar, digitChar, otherChar])` no Spark SQL local e no caminho de funções Connect. A execução reconhece as categorias Unicode de letra maiúscula, letra minúscula e dígito decimal; substituições nulas deixam os caracteres originais. Os argumentos de substituição são constantes de um ponto de código. A versão da tabela Unicode pode diferir da versão fornecida pelo JDK usado pelo Spark.


`startswith(str, prefix)` e `endswith(str, suffix)` agora são funções nativas do motor SQL Rust e do caminho Connect, com comparação literal sobre strings ou binários e propagação de `NULL`.


`substring_index(str, delim, count)` também roda no motor SQL Rust e no Connect. A busca é literal e sensível a maiúsculas, propaga `NULL`, aceita contagem assinada e segue a regra Spark para delimitador vazio, zero e contagem maior que as ocorrências.


`contains(left, right)` está disponível em SQL e Connect no motor Rust, com busca literal em string/binário e propagação de `NULL`.


`instr` está registrado no SQL/Connect Rust com ocorrências sobrepostas, direção reversa e índices por ponto de código. Collations explícitas do Spark fora da comparação binária seguem como lacuna.


As funções de busca de texto implementadas (`contains`, `startswith`, `endswith`, `substring_index` e `instr`) ainda não aplicam collations explícitas do Spark; o inventário as mantém como parciais até essa camada ser compatibilizada.

`soundex(str)` agora usa um UDF Rust em SQL local e Spark Connect, reproduzindo a tabela US-English e a regra byte a byte de `UTF8String.soundex` do Spark. Strings vazias e nulas, prefixos não ASCII e delimitadores não alfabéticos seguem o comportamento do código oficial; resta a auditoria diferencial de análise de tipos e erros.

`url_encode`, `url_decode` e `try_url_decode` agora usam UDFs Rust no SQL local e Connect. A codificação segue form encoding UTF-8 com `+` para espaços e escapes `%HH`; o decoder normal retorna erro para percent escapes inválidos e `try_url_decode` retorna `NULL`. Collations, erro Spark exato e wrapper PySpark clássico continuam sob auditoria.

`sha(expr)` foi registrado como alias nativo de `sha1(expr)` no SQL local e no Connect, conforme a documentação Spark 4.3.0. Coerções e resolução do wrapper PySpark clássico seguem em auditoria.

`len(expr)` agora é alias SQL local/Connect de `length(expr)`, preservando as contagens Spark para pontos de código UTF-8 e bytes binários, incluindo espaços e zeros finais conforme o provider registrado. A documentação Spark 4.3.0 lista os dois nomes com a mesma semântica; a auditoria diferencial permanece pendente.

`character_length(expr)` também resolve para o provider `length` em SQL e Connect, compartilhando a contagem de strings e binários do Spark.

`bit_length(expr)` e `octet_length(expr)` agora usam UDFs Rust no SQL local e Connect. Ambas contam bytes UTF-8 ou bytes binários e retornam `INT`; `bit_length` multiplica a contagem por oito com overflow de `INT` compatível com a expressão Catalyst. A implementação segue [BitLength e OctetLength do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/stringExpressions.scala); coerções implícitas e erro exato ainda precisam de auditoria diferencial.

`replace(str, search[, replace])` agora é um UDF Rust registrado no SQL e Connect, com o argumento `replace` opcional, substituição literal de todas as ocorrências e sem alteração quando a busca é vazia, conforme Spark 4.3. Os testes SQL/Connect cobrem strings Unicode e NULLs. Collations ICU/LCASE e paridade exata de coerção/diagnóstico continuam pendentes; evidências em `native_sql_replace_compat.rs` e `native_connect_replace.rs`.

`parse_url` e `try_parse_url` estão registradas como UDFs Rust para SQL local e Connect. O parser aceita URLs absolutas, extrai as partes Spark documentadas e retorna `NULL` nas falhas de `try_parse_url`; a diferença entre o parser WHATWG de Rust e `java.net.URL` ainda deixa casos de normalização, esquemas não HTTP e erros sob auditoria.

`getbit(expr, pos)` está registrada como UDF Rust no SQL local e Connect. Ela propaga `NULL`, retorna `TINYINT`, conta bits da direita para a esquerda e rejeita posições fora da largura do tipo inteiro. A implementação segue `BitwiseGet` do Spark 4.3.0; a equivalência de mensagens/metadata de erro e coerções implícitas ainda precisa de comparação diferencial.


`position` e `locate` estão implementadas no motor SQL Rust e Spark Connect com índices por ponto de código e retorno 0 para início inválido/nulo. A comparação de collations explícitas continua pendente.

`StringIndexer` e `StringIndexerModel` agora têm núcleo local: ajuste de labels string com ordenação Spark por frequência/alfabeto e transformação `error`/`skip`/`keep` em índices `f64`. Conversão numérica/NaN, metadata DataFrame, identificação das linhas removidas em `skip` e persistência permanecem pendentes.

`IndexToString` agora mapeia índices `f64` para labels explícitos com conversão para `INT` compatível com JVM; metadata nominal de entrada, outros tipos numéricos, schema DataFrame e persistência permanecem pendentes.

`QuantileDiscretizer` e `QuantileDiscretizerModel` agora têm núcleo local Rust: o ajuste ignora nulos/NaN, normaliza zero com sinal, seleciona quantis empíricos exatos e remove splits duplicados; a transformação usa limites `-∞/+∞` e semântica do `Bucketizer`, incluindo `handleInvalid=error/skip/keep`. O Spark calcula quantis distribuídos com sumários Greenwald-Khanna e tolerância de rank (`relativeError`), então splits podem divergir quando há empates ou quando a posição está dentro dessa tolerância. Integração DataFrame/distribuída, metadata e persistência continuam pendentes.

`UnivariateFeatureSelector` agora calcula localmente os escores chi-quadrado, ANOVA F e regressão F e aplica os cinco modos Spark de seleção, com transformação de vetores densos/esparsos. `ChiSqSelector` também cobre seus cinco modos e seleção por p-value. Ambos ainda precisam de integração DataFrame, execução distribuída, metadata e paridade numérica Commons Math.

`Word2Vec` agora tem treino local Rust skip-gram com hierarchical softmax, embeddings de palavras e frases e busca de sinônimos por cosseno. O seed local é determinístico e cada matriz de treino tem limite de 32 milhões de floats; particionamento/redução Spark, RNG XORShift, DataFrame e persistência ainda não têm paridade.

`FPGrowth` e regras de associação agora têm núcleo local Rust com FP-trees condicionais, frequência/suporte, confiança, lift, conviction e predição de itens novos. `minSupport` e `minConfidence` usam os defaults Spark; o limite local opcional de tamanho reduz a explosão combinatória. A implementação ainda não reproduz PFP distribuído, DataFrame/schema nem persistência Spark.

`PrefixSpan` agora tem um minerador local em Rust para sequências de itemsets: aplica `minSupport`, `maxPatternLength`, retorna frequência/suporte e mantém `maxLocalProjDBSize` na configuração. O caminho distribui/projeta prefixos apenas localmente, com limites de entrada, busca e número de padrões para proteger a memória/stack do notebook. A distribuição RDD Spark, a conversão DataFrame/PySpark, a ordem não determinística do Spark e a persistência do modelo ainda não estão cobertas. A semântica dos parâmetros foi conferida em [PrefixSpan.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/mllib/fpm/PrefixSpan.scala).

`Statistics` em `engine-ml` calcula resumo multivariado de vetores densos/esparsos e correlações Pearson/Spearman em lote. Os resumos incluem média, variância amostral, extremos, normas L1/L2 e contagens não nulas; Spearman usa postos médios para empates. `StreamingStatistics`, agregação distribuída/ponderada e wrappers Matrix Spark ainda faltam.

`RegressionMetrics` em `engine-ml` calcula localmente MAE, MSE, RMSE, R² e variância explicada para fatias numéricas, com pesos opcionais finitos e não negativos. As fórmulas principais seguem [RegressionMetrics do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/mllib/evaluation/RegressionMetrics.scala). A API do `RegressionEvaluator` sobre DataFrame, agregação distribuída e tratamento de nulos/tipos do Spark ainda faltam; pesos fracionários e erros numéricos precisam de comparação diferencial.

`BinaryClassificationMetrics` agora calcula localmente área ROC e PR para scores e labels, agrupando scores empatados e aceitando pesos e `numBins`. Segue [BinaryClassificationMetrics do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/mllib/evaluation/BinaryClassificationMetrics.scala) e [AreaUnderCurve](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/mllib/evaluation/AreaUnderCurve.scala). DataFrame/vetores e particionamento RDD ainda não têm paridade; limites de downsampling podem variar com partições, e scores NaN são rejeitados localmente.

`MulticlassClassificationMetrics` agora calcula matriz de confusão, accuracy, precisão, recall/TPR, FPR, F-measure, médias ponderadas e Hamming loss em lote local. A semântica foi comparada com [MulticlassMetrics](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/mllib/evaluation/MulticlassMetrics.scala) e [MulticlassClassificationEvaluator](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/evaluation/MulticlassClassificationEvaluator.scala). DataFrame, vetores de probabilidade/logLoss e execução distribuída faltam; label não observado em métricas por classe pode divergir do erro Spark.

`MultilabelClassificationMetrics` oferece em Rust local as 12 métricas do `MultilabelClassificationEvaluator`: subsetAccuracy, accuracy/Jaccard, hammingLoss, precision, recall, f1Measure, variantes `ByLabel` e micro médias. As fórmulas seguem [MultilabelSummarizer](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/mllib/evaluation/MultilabelMetrics.scala) e [MultilabelClassificationEvaluator](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/evaluation/MultilabelClassificationEvaluator.scala), incluindo divisão IEEE para arrays vazios, ordenação sensível em subsetAccuracy, divisão por total global de labels no Hamming loss e erro quando uma métrica por label não tem entrada de verdadeiro positivo. A API verifica valores repetidos por array, precondição documentada pelo Spark. Conversão de colunas DataFrame, validação de schema, persistência e agregação distribuída seguem pendentes.

`DecisionTreeClassifier` agora treina uma árvore local em Rust para vetores numéricos densos e esparsos, com Gini/entropy, `maxDepth`, `maxBins`, `minInstancesPerNode` e `minInfoGain`, além de predição de classe, probabilidades, contagens brutas e importâncias de atributo. A entrada é limitada a 100 mil linhas, 5 milhões de células, 20 milhões de passos de busca, 100 mil nós e 1.024 classes para conter uso de memória e tempo. A discretização usa amostragem determinística local de fronteiras e ainda difere dos bins quantílicos distribuídos de Spark. Features categóricas, pesos, poda `pruneTree`, thresholds, integração DataFrame/schema, treinamento distribuído e persistência continuam pendentes. Os parâmetros principais seguem [DecisionTreeClassifier.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/classification/DecisionTreeClassifier.scala) e [RandomForest.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/tree/impl/RandomForest.scala).

`RandomForestClassifier` agora monta uma floresta local em Rust a partir das árvores nativas, com `numTrees`, `maxDepth`, `maxBins`, `minInstancesPerNode`, `minInfoGain`, Gini/entropy, `bootstrap`, `subsamplingRate`, `featureSubsetStrategy`, `seed`, votos e probabilidades por classe. A seleção de features é por árvore (Spark seleciona por nó), a amostragem e RNG são determinísticos locais (não replay Spark), e o default local usa seed 0. Modelos são limitados a 128 árvores e 100 milhões de células cumulativas. Features categóricas, pesos, poda, limiares, APIs DataFrame/distribuídas e persistência ainda faltam. A semântica de ensemble e parâmetros foi conferida em [RandomForestClassifier.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/classification/RandomForestClassifier.scala) e [RandomForest.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/tree/impl/RandomForest.scala).

`ClusteringEvaluator` agora calcula silhouette local em Rust para distâncias squaredEuclidean e cosine, com pesos não negativos. As estatísticas por cluster seguem as fórmulas de [`ClusteringMetrics.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/evaluation/ClusteringMetrics.scala), incluindo ajuste para excluir o próprio ponto do cluster de origem e média final ponderada. A implementação aceita vetores densos, limita linhas/estatísticas/operações para proteger o notebook, e ainda não cobre sparse vectors, conversão DataFrame/schema, distribuição nem persistência.

`LogisticRegression` agora tem treino binomial local em Rust sobre vetores densos/esparsos, com L-BFGS, busca linear, L2, pesos, intercepto e predição de probabilidade/classe. O escopo ainda difere do [LogisticRegression Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/classification/LogisticRegression.scala): multinomial, L1/elastic net, padronização, DataFrame, agregação distribuída, metadata e persistência permanecem pendentes.

`LinearRegression` agora ajusta localmente mínimos quadrados ponderados com intercepto opcional e L2 em vetores densos/esparsos, usando QR incremental de Givens para reduzir a memória. O limite é 2.048 atributos; DataFrame, execução distribuída, padronização/solvers Spark, elastic net, perda Huber e persistência ainda faltam, conforme o escopo do [LinearRegression Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/regression/LinearRegression.scala).

`ALS` agora ajusta fatores localmente para feedback explícito e implícito com regularização ALS-WR, incluindo confidence ponderada por `alpha`, previsão e recomendação de itens ainda não vistos. A seed local é determinística e há limites de rank/storage para proteger o notebook; fatores não negativos, distribuição em blocos RDD, DataFrame e persistência Spark continuam pendentes.

O novo crate `engine-graph` oferece grafo local genérico sem JVM: construção validada, triplets, `map_vertices`, `map_edges`, `map_triplets`, `join_vertices`, `outer_join_vertices`, reverse, subgraph, mask, `group_edges`, coleta de vizinhos por direção, graus, agregação de mensagens, Pregel local, PageRank, componentes conectados fracos (21 casos Spark4.3.0 cobrindo limites de iteração e componentes dirigidos; classe de erro para limite zero ainda difere; ver `docs/pt/graph-connected-components-2026-12-21.md`) e componentes fortemente conectados (SCC GraphX verificada em 4 limites; erro zero tem classe Rust diferente; ver `docs/pt/graph-strongly-connected-components-2026-12-22.md`), `label_propagation` local (45 saídas comparadas com Spark 4.3.0; 30 probes confirmam divergência de vencedores em empates por ordem/partição, enquanto Rust escolhe o menor ID; ver `docs/pt/graph-label-propagation-2026-12-22.md`), `shortest_paths` por landmarks com BFS reversa, comparado em 35 casos ao Spark 4.3.0 (saltos dirigidos até landmarks; ver `docs/pt/graph-shortest-paths-2026-12-21.md`), contagem local de triângulos (11 casos comparados a Spark 4.3.0, incluindo orientação, paralelas, self-loops e vazio; ver `docs/pt/graph-triangle-count-2026-12-21.md`) e geradores locais de grid/star, `random_graph`, `generate_random_edges`, `log_normal_graph` e `rmat_graph`, além de `Graph::from_vertices_and_edges_with_merge` para mesclar IDs explícitos duplicados e preencher endpoints ausentes; e `GraphLoader::edge_list_file` para listas de arestas locais; `VertexRDD::minus` e `minus_ids` fazem diferença por VertexId local; `aggregate_using_index` reduz mensagens locais por ID e mantém somente IDs do índice; `left_join` e `left_zip_join` chamam callbacks para cada vértice esquerdo com valor opcional do lado direito; `inner_join` e `inner_zip_join` retornam somente matches e aplicam o callback sob demanda; `VertexRDD::from_pairs` cria uma coleção local deduplicada com número explícito de partições; `VertexRDD::filter` conserva metadata de partições locais e teve saída, casos vazios e IDs extremos comparados ao Spark 4.3.0 (`docs/pt/vertex-rdd-filter-2026-12-22.md`); `VertexRDD::with_edges` e `reverse_routing_tables` constroem e invertem rotas por vertex/edge partition, com shipping local comparado ao Spark 4.3.0 para edges paralelas, self-loop, endpoints sem atributo e vértices filtrados (`docs/pt/vertex-rdd-routing-tables-2026-12-22.md`); `VertexRDD::ship_vertex_ids` devolve IDs visíveis por edge partition, deduplicados e sem atributos ausentes/filtrados, comparado a GraphX em cinco edge partitions incluindo uma vazia (`docs/pt/vertex-rdd-ship-vertex-ids-2026-12-22.md`); `EdgeRDD::inner_join` combina edges pelo par direcionado de endpoints; `EdgeRDD::map_values` transforma atributos mantendo endpoints, ordem, multiplicidade e partições locais (comparado com Spark 4.3.0 em `docs/pt/edge-rdd-map-values-2026-12-22.md`); `EdgeRDD::reverse` inverte os endpoints, preservando payload, ordem e partição locais (Spark 4.3.0 diferencialmente verificado em `docs/pt/edge-rdd-reverse-2026-12-22.md`); `VertexRDD::reindex` retorna a falha de requisito observada no Spark 4.3.0; os zip joins rejeitam contagens locais conhecidas e diferentes, conforme a verificação Spark observada. O ciclo de cache das transformações GraphX também foi comparado com Spark 4.3.0: `map_vertices` mantém o tipo e persiste somente vértices, `map_vertices_to` muda o tipo e persiste ambas as coleções, `map_edges` preserva o cache dos vértices e não persiste as arestas transformadas, e `map_triplets` persiste vértices mas não as novas arestas; `join_vertices`/`outer_join_vertices` preservam o tipo e compartilham cache da VertexRDD de origem, enquanto `outer_join_vertices_to` modela o caminho de tipo alterado (`docs/pt/graph-join-cache-lifecycle-2026-12-22.md`); as flags locais são compartilhadas por aliases que retêm a mesma coleção, mas não simulam StorageLevel físico (`docs/pt/graph-transform-cache-2026-12-22.md`, `docs/pt/graph-shared-cache-lifecycle-2026-12-22.md`). Os geradores aleatórios limitam a entrada a 1 milhão de vértices e 2 milhões de arestas para proteger a memória do processo/notebook; `generate_random_edges` reproduz `java.util.Random` para seeds diferentes de -1, enquanto -1 inicia um fluxo local novo. O R-MAT usa as probabilidades GraphX (.45/.15/.15/.25), e os fluxos de seed, amostragem log-normal, conjunto de vértices e layout dos outros geradores não reproduzem integralmente RNG/particionamento Scala. A busca de caminhos conta arestas direcionadas, ignora atributos de aresta e omite landmarks inalcançáveis em cada mapa de resultado; executa uma busca local por landmark. `GraphLoader::edge_list_file` lê caminhos locais, aplica orientação canônica opcional e ignora comentários/vazios; Hadoop/HDFS, URIs e partições RDD ficam fora desse leitor. Particionamento GraphX/RDD, execução distribuída e persistência física permanecem pendentes; `Graph::is_checkpointed`/`get_checkpoint_files` agora acompanham o checkpoint local de vértices e arestas, mas a escrita síncrona não reproduz o lifecycle lazy de dois RDDs no Spark (`docs/pt/graph-checkpoint-status-2026-12-22.md`). A semântica de Pregel foi comparada com [Pregel.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Pregel.scala), ShortestPaths com [ShortestPaths.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/lib/ShortestPaths.scala), e geradores com [GraphGenerators.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/util/GraphGenerators.scala), e label propagation com [LabelPropagation.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/lib/LabelPropagation.scala).

As operações estruturais GraphX também seguem o ciclo de cache observado em Spark 4.3.0: `group_edges` compartilha cache de vértices com a origem; `subgraph` e `remove_self_edges` cacheiam os vértices da origem, preservam o estado anterior das arestas e deixam as coleções de saída sem cache; `convert_to_canonical_edges` retorna coleções cacheadas sem alterar a origem. As flags locais compartilham estado entre aliases, mas não materializam StorageLevel físico nem execução distribuída ([comparação e limites](pt/graph-structural-cache-lifecycle-2026-12-22.md)). Chamadas `aggregate_messages`, `aggregate_messages_with_fields`, graus e coletas também marcam as flags dos vértices da origem e preservam o cache das arestas, como GraphX `aggregateMessages` ([verificação](pt/graph-aggregate-cache-lifecycle-2026-12-22.md)). Os métodos `aggregate_messages` retornam `VertexRDD` local e têm `_map` como conveniência eager; contagem, IDs de edge partition e `VertexRoutingTable` local são propagados quando Graph vem de `PartitionedGraph`; `from_partitioned_with_vertex_partitions` aceita explicitamente contagens diferentes (Spark confirmou vertices3/edges4) e recalcula rotas com a contagem de vértices; `edge_rdd` reutiliza o layout compatível, `vertex_rdd` e agregações mantêm rotas, `reverse` troca flags source/destination, e `subgraph`/`mask`/`group_edges` preservam layout e metadata como GraphX. `convert_to_canonical_edges` reconstrói o novo layout por hash das chaves canônicas e recalcula rotas quando as contagens locais são conhecidas; graphs planos mantêm contagens desconhecidas e não inferem `defaultParallelism`. Transporte e shuffle distribuídos seguem pendentes ([contagem](pt/graph-vertex-partition-count-2026-12-22.md), [rotas e layout](pt/graph-edge-partition-layout-2026-12-22.md), [canonicalização](pt/graph-canonical-edge-routing-2026-12-22.md)).

`zip_with_index` agora calcula e cacheia uma única tabela de prefixos das partições na primeira materialização, preservando índices por partição e ordem local sem recalcular prefixos quadráticos. `zip_with_unique_id` mantém a fórmula Spark `índice_local * número_de_partições + id_da_partição` sem contar elementos. O Spark dispara um job de contagem ao construir `zipWithIndex`; o RDD local posterga a contagem até sua primeira leitura, pressupõe que a fonte repita os mesmos dados entre contagem e leitura e usa `u64` com erro por overflow em vez de `Long` assinado. Referências: [RDD.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/rdd/RDD.scala) e [ZippedWithIndexRDD.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/rdd/ZippedWithIndexRDD.scala).

`json_array_length` e `json_object_keys` agora analisam JSON em Rust para SQL local e Connect. Ambas aceitam somente arrays/objetos no nível superior; entrada inválida, JSON válido de outro tipo e nulos resultam em `NULL`. `json_object_keys` preserva ordem de inserção com `serde_json` e a feature `preserve_order`. A semântica segue a [documentação JSON do Spark 4.3.0](https://spark.apache.org/docs/4.3.0/api/sql/json-functions/); coerções, metadata de collation e wrapper PySpark clássico ainda precisam de auditoria diferencial.

`get_json_object(json_txt, path)` agora tem UDF Rust para SQL local e Connect. O parser cobre `$`, chaves por ponto ou colchetes, índices positivos de array e wildcards `.*`/`[*]`; escalares string retornam sem aspas e resultados de wildcard são JSON compacto. JSON/path inválidos, nulos e caminhos sem correspondência retornam `NULL`. Filtros, recursão e demais extensões da gramática JSONPath Catalyst permanecem pendentes; referência: [GetJsonObject no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/jsonExpressions.scala).

`format_number(value, scale)` agora está registrada em Rust para SQL local e Connect. A escala INT não negativa arredonda em modo HALF_EVEN e agrupa milhares; escala negativa, escala acima de 1000, entradas nulas e padrões inválidos retornam NULL. O overload STRING aceita apenas uma seção positiva DecimalFormat composta por `0`, `#`, vírgula de agrupamento e ponto decimal (limite de 512 caracteres); escapes, subpadrões negativos, símbolos localizados e notação científica ainda não são cobertos. PySpark usa o plano SQL nativo, mas a validação differential e a paridade completa de padrões/erros Spark continuam pendentes.

`levenshtein(str1, str2[, threshold])` agora está registrada como UDF Rust para SQL local e Connect. Calcula distância de edição por caracteres Unicode; o overload com limite retorna `-1` quando a distância o excede e qualquer argumento nulo propaga `NULL`. Isso segue a [expressão Levenshtein do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/stringExpressions.scala). Collations não binárias, casts implícitos de tipos que não sejam STRING/INT e paridade exata de diagnósticos continuam pendentes.

`luhn_check(str)` foi registrada como UDF Rust para SQL local e Connect, com propagação de `NULL`, verificação Luhn e validação de dígitos decimais BMP compatível com o processamento de `char` UTF-16 do Spark 4.3.0. Tabelas Unicode mais novas que as do runtime Java usado pelo Spark e os diagnósticos exatos ainda requerem comparação differential.

`conv(num, from_base, to_base)` agora está registrada em Rust no SQL local e em Spark Connect. O núcleo reproduz o intermediário unsigned de 64 bits do Spark, bases de entrada 2–36, bases de saída positivas (unsigned) ou negativas (com sinal), trim de espaços ASCII, interrupção no primeiro dígito inválido e conversão para maiúsculas; overflow respeita o modo ANSI ou usa o sentinel unsigned `-1`. Casts implícitos, collations e classe/mensagem exata do erro ANSI ainda precisam de validação diferencial com o Catalyst 4.3.0, conforme [`Conv`](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/mathExpressions.scala) e [`NumberConverter`](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/NumberConverter.scala).

`trim`, `btrim`, `ltrim` e `rtrim` têm implementação Rust para SQL local e Connect, com corte por conjunto de caracteres Unicode, propagação de `NULL` e sintaxe SQL `BOTH`/`LEADING`/`TRAILING ... FROM ...`. `btrim` também aceita entrada e conjunto BINARY. Testes focais cobrem sintaxe, Unicode, conjuntos customizados, NULLs e bytes binários; collation, coerções e serialização do frontend PySpark continuam pendentes de auditoria diferencial.

`substring`/`substr` agora usam UDF Rust em SQL e Connect: STRING é cortada por ponto de código, BINARY por byte, posição zero inicia no primeiro item, posição negativa conta do fim e comprimento negativo produz vazio. SQL e Connect cobrem aliases, Unicode, BINARY, tipos Arrow View/Large e NULLs. Conversão/overflow INT em modo ANSI, collations e serialização do cliente PySpark ainda precisam de comparação.

`greatest` e `least` continuam usando o provider escalar DataFusion, agora com testes SQL para NULLs individuais e totais, coerção INT/DOUBLE e strings. NaN, DECIMAL, tipos temporais/complexos, collations e erros exatos ainda precisam de validação contra Spark.

`DataFrame.nearestByJoin` agora é planejado em Rust a partir da relação Spark Connect. Para ranking escalar ordenável, suporta `exact`/`approx`, direção distância/similaridade, top-K independente por linha esquerda e tipos inner/leftouter. A execução é local e materializa o produto cartesiano, com limite de 5 milhões de pares para proteger memória; nomes de coluna duplicados entre os lados, resolução Connect de plan IDs, desempates determinísticos e estratégias indexadas permanecem pendentes. A API PySpark 4.3.0 descreve o cálculo cartesiano atual e desempates não especificados: https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.nearestByJoin.html.

`first(expr[, isIgnoreNull])` e `last(expr[, isIgnoreNull])` agora são UDAFs nativos Rust no SQL local e Spark Connect. Preservam o primeiro ou último valor na ordem local de agregação, inclusive `NULL` quando `isIgnoreNull=false`, e permitem ignorar nulos quando o segundo argumento booleano é verdadeiro. O Spark exige que esse argumento seja um literal booleano; o UDAF ainda não valida que ele seja constante, e a ordem/merge distribuída segue não determinística como no Spark. Semântica auditada em [First.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/First.scala) e [Last.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Last.scala).

`uniform(min, max[, seed])` agora é um UDF Rust para SQL local e Spark Connect. Bounds numéricos e seed opcional devem ser constantes; seed `NULL` usa 0, em linha com a coerção documentada pelo Spark para `rand(NULL)`. O resultado usa os casts e a fórmula `min + (max - min) * rand(seed)` do Catalyst, com a sequência XORShift do Spark para a partição 0 em uma única batch. A interface ScalarUDF do DataFusion não expõe índice de partição e o UDF reinicializa por batch; portanto a sequência seeded ainda pode diferir em execução multipartição/multibatch. Casts Decimal, coerção de tipos e diagnósticos ainda precisam de comparação diferencial. Fonte auditada: [randomExpressions.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/randomExpressions.scala).


`try_add`, `try_subtract`, `try_multiply`, `try_divide` e `try_mod` agora têm UDFs Rust para SQL local e Connect. O recorte suporta inteiros signed e ponto flutuante, converte overflow e divisão/módulo por zero para `NULL` como o modo TRY do Catalyst e propaga nulos. `try_divide` produz DOUBLE para números e preserva o tipo de intervalos `YearMonth`, `DayTime` e `MonthDayNano`; soma, subtração e multiplicação também preservam esses tipos, com overflow como `NULL`. `try_add(date, dias)`, `try_add(dias, date)` e `try_subtract(date, dias)` suportam dias `TINYINT`, `SMALLINT` e `INT`; DATE também aceita YEAR-MONTH em ambas as ordens, subtração YEAR-MONTH, intervalos DAY-TIME com componente de milissegundos zero e `MONTH-DAY-NANO` com componente de nanos zero; componentes temporais não zero viram `NULL` no modo TRY. TIMESTAMP aceita soma e subtração com os três intervalos e respeita o fuso horário da sessão; TIME aceita intervalos de duração e retorna `NULL` fora do dia. Testes cobrem ajuste de fim de mês, propagação de NULL, overflow de DATE/TIME e mudança de horário de verão. DECIMAL tem cobertura SQL/Connect para os cinco operadores, incluindo overflow e NULL; `try_mod` também cobre restos negativos, divisor zero e `MIN_VALUE % -1`. Precisão extrema, coerções amplas e diagnósticos exatos seguem pendentes. A auditoria foi feita em [arithmetic.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala), que define TRY como captura de erros aritméticos e NULL.

`randstr(length[, seed])` agora roda em Rust para SQL local e Connect: usa o alfabeto ASCII `0-9`, `a-z`, `A-Z` e o fluxo XORShift do Spark para a partição local 0. Comprimento e seed precisam ser constantes; entradas nulas seguem o comportamento Spark de tamanho/seed zero. O motor limita strings a 1.000.000 caracteres e a saída por batch a 64 MB para proteger o notebook. Como o UDF do DataFusion não recebe índice de partição nem preserva estado entre batches, replay seeded distribuído/a cada batch ainda difere. Fonte: [RandStr em randomExpressions.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/randomExpressions.scala) e [ExpressionImplUtils.randStr](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/java/org/apache/spark/sql/catalyst/expressions/ExpressionImplUtils.java).

`bround(expr[, d])` agora é uma UDF Rust para SQL local e Spark Connect com arredondamento HALF_EVEN. Preserva tipos inteiros/flutuantes, deriva precisão e escala decimal pelo `RoundBase`, exige escala INT constante e propaga nulos; não finitos permanecem iguais. Overflow Decimal vira `NULL`; modo ANSI para overflow integral, Decimal256 e mensagens exatas ainda precisam de comparação diferencial. Fonte: [BRound/RoundBase no Catalyst Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/mathExpressions.scala).

`to_number(expr, fmt)` e `try_to_number(expr, fmt)` estão registradas como UDFs Rust para SQL local e Connect. Para formato literal, a saída deriva precisão e escala do número de posições `0`/`9`, como no Catalyst; `to_number` retorna erro de execução para valor inválido, enquanto `try_to_number` retorna `NULL`. O parser cobre os formatos numéricos comuns com `0`, `9`, `D`, `G`/`,`, `$`, `S`, `MI` e `PR`. Entradas são limitadas a 4096 bytes e formatos a 512 caracteres; formatos não literais são rejeitados. Tokens localizados, alguns posicionamentos de sinais/cifrão e a validação exata das regras de agrupamento ainda precisam de paridade diferencial. Referências: [ToNumberBase no Catalyst Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/numberFormatExpressions.scala), [ToNumberParser](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/ToNumberParser.scala) e [padrões numéricos](https://spark.apache.org/docs/4.3.0/sql-ref-number-pattern.html).

`to_varchar(expr, format)` e o alias Catalyst `to_char` agora são UDFs Rust para SQL local e Connect. O formatador numérico segue o alinhamento de dígitos do `ToNumberParser` Catalyst: sequência inteira iniciada por `0` preenche com zero, posições opcionais preenchem com espaço, casas fracionárias faltantes preenchem com zero, agrupadores só aparecem depois de um dígito renderizado, sinais `S`/`MI` e `PR` rotacionam em torno do preenchimento e overflow imprime `#` nas posições numéricas disponíveis. Também formata Date32/Date64/timestamp/time pelos padrões Spark já usados em `date_format` e binários em `base64`, `hex` ou `utf-8`. Formatos numéricos/binários devem ser literais; todos os formatos têm limite de 512 caracteres e o caminho binário limita entrada a 16 MiB. Formatos localizados, bordas de conversão de ponto flutuante, diagnósticos exatos e cobertura completa de padrões de data ainda requerem comparação diferencial. Referências auditadas: [ToCharacterBuilder no Catalyst Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/numberFormatExpressions.scala) e [ToNumberParser](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/ToNumberParser.scala).

`GaussianMixture` / `GaussianMixtureModel` agora oferecem EM local em Rust sobre `MlVector` denso ou esparso: `k`, `maxIter`, `tol`, `seed`, pesos de linha opcionais, covariância full ou diagonal, pesos do mixture, log-likelihood, probabilidades e predição. Para proteger o notebook, o núcleo limita entrada a 50 mil linhas, 32 dimensões, 5 milhões de células linha×feature×componente e 100 iterações. A inicialização local usa amostragem determinística de linhas; Spark 4.3 faz `takeSample` com reposição de cinco amostras ponderadas por componente, e as reduções locais mudam arredondamentos. O Spark aprende covariâncias full (inicializando com variâncias diagonais); modo diagonal aqui é extensão Rust. API Estimator/Model de DataFrame/PySpark, schema/metadata, treinamento distribuído, summary e persistência Spark não estão cobertos. Referência auditada: [GaussianMixture.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/mllib/src/main/scala/org/apache/spark/ml/clustering/GaussianMixture.scala).

`mode(expr[, deterministic])` agora é uma UDAF Rust para SQL local e Connect. Ignora nulos, retorna `NULL` em grupo vazio e desempata pelo menor valor quando `deterministic=true`; testes cobrem esses casos com INT/STRING e entrada vazia. O estado limita cada grupo a 100 mil valores distintos. Collations, valores complexos, normalização de NaN/zero negativo, validação constante do argumento e `mode() WITHIN GROUP` seguem sem paridade validada. Referência: [Mode.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Mode.scala).

`lpad` e `rpad` agora têm providers Rust compartilhados por SQL local e Connect. STRING usa code points Unicode; BINARY preserva bytes e usa `0x00` como padding default; pads mistos seguem o overload STRING de Spark 4.3. A sessão implementa `spark.sql.legacy.lpadRpadAlwaysReturnString` com Set/Get/Unset no Connect. A execução limita a saída local a 16 MiB por valor e 64 MiB por batch; collations e mensagens exatas de análise ainda requerem paridade diferencial. `DataFrame.sampleBy` também foi revisado contra o Spark 4.3: RNG seeded por partição local, estratos não mapeados com fração zero e limites incrementais de entrada/saída; chaves de estrato compostas e reprodução idêntica entre layouts de cluster seguem pendentes.

`overlay(input, replace, pos[, len])` agora sobrescreve o provider de backend com UDF Rust em SQL local e Connect: STRING indexa code points, BINARY indexa bytes, comprimento omitido/negativo usa a largura do replacement, e `len=0` insere sem remover. A função impõe os limites locais antes de alocar saída por valor (16 MiB) e por batch (64 MiB); collations e diagnósticos de análise exatos seguem parciais. `to_json` também está registrado em Rust, e o Project Connect expande `struct(*)`, habilitando os planos `DataFrame.toJSON()`. A serialização local cobre tipos aninhados comuns e `ignoreNullFields`; formatos e opções restantes seguem parciais. O helper `ConnectSession::execute_plan_json_partitions` mantém limites de linhas, Arrow e bytes.

`explode`, `explode_outer`, `posexplode` e `posexplode_outer` são geradores nativos para arrays e MAPs em SQL local e Project Connect. Connect aceita uma coluna `ARRAY` ou `MAP` direta por Project; os testes verificam chaves/valores alinhados, posições zero-based e MAP NULL em `explode_outer`. SQL local expande MAPs para `key`/`value` no `explode` e para `pos`/`key`/`value` nos geradores `posexplode`. A inferência local cobre construtores MAP, projeções diretas de subquery/CTE e colunas MAP com schema conhecido em tabelas registradas. As variantes outer preservam uma linha nula para coleções nulas/vazias. Múltiplos geradores e diagnósticos exatos permanecem pendentes. O alias SQL `dateadd` usa o provider nativo `date_add`; coerções e bordas da aritmética de datas ainda precisam de comparação diferencial.

`array_contains(array, value)` substitui o alias DataFusion `array_has` por um provider Rust que preserva a semântica Spark de três valores: sem match e com elemento nulo, retorna `NULL`; match retorna `true`, sem match nem nulos retorna `false`. A execução limita entrada a 1 milhão de linhas, 128 MiB Arrow e 8 milhões de elementos varridos. Coerções e igualdade de valores complexos ainda precisam de validação diferencial.

`translate(input, from, to)` agora é uma UDF Rust nativa para strings em collation binária: mapeia pontos de código Unicode, remove caracteres de `from` sem correspondente em `to` e propaga NULL. Há limite local de 1 milhão de code points no mapa e 64 MiB de saída por batch. Collations não binárias e comparação diferencial ampla com Spark ainda faltam.

`typeof(expr)` retorna nomes DDL Spark para tipos Arrow escalares e aninhados comuns. A reescrita SQL converte literais inteiros sem sufixo e dentro de INT em casts INT só dentro de `typeof`, preservando `L`, literais fora do alcance e casts explícitos. Testes cobrem `typeof(1)`, expressão aritmética, BIGINT, FLOAT, ARRAY e STRUCT; collations e tipos de extensão Spark ainda precisam de comparação diferencial. A função segue a definição DDL do [catálogo SQL Spark 4.3.0](https://spark.apache.org/docs/4.3.0/sql-ref-functions-builtin.html).

`timestamp_micros`, `timestamp_millis` e `timestamp_seconds` estão registrados como UDFs Rust. Os testes verificam unidades de época, segundos fracionários negativos, precisão Decimal e `NULL` para NaN/infinito; overflow e coerções completas ainda precisam de comparação diferencial com Spark.

`hour`, `minute` e `second` agora extraem componentes de TIME, DATE, TIMESTAMP e STRING no SQL local e Connect; resultados são INT e timestamps LTZ usam o fuso da sessão. Testes verificam TIME e strings de timestamp. O parser de literais `TIMESTAMP_NTZ`/`TIMESTAMP_LTZ` e outras coerções ainda precisam de comparação diferencial.

`collect_list` e `collect_set` agora têm agregadores nativos Rust. Ignoram NULL; a lista preserva duplicatas, enquanto o conjunto remove duplicatas. Há limites locais de itens e memória por grupo; ordem após merge distribuído e igualdade Spark para valores complexos ainda não têm paridade verificada.

`DataFrame.mapInArrow` e `mapInPandas` executam callbacks reais em um worker Python local por meio de Arrow IPC; `GroupedData.applyInPandas` também executa callbacks reais após o agrupamento local em Rust, incluindo chaves NULL. Os testes passaram com as dependências declaradas em `crates/engine-connect/python-requirements.txt`. Barrier, ResourceProfile, `additional_includes`, agrupamento stateful e scheduler distribuído seguem pendentes. `PandasCogroupedOps.applyInArrow` (eval 210) também usa CoGroupMap em Rust, com callbacks PyArrow Table de dois ou três argumentos e schema validado; permanece limitado à execução local com limites de volume.

`from_avro`, `to_avro`, `schema_of_avro`, `from_protobuf` e `to_protobuf` agora são nativas em Rust para SQL local e Connect, sem os pacotes spark-avro/spark-protobuf. Avro usa arrow-avro (datums sem framing, mapeamento de tipos do Spark: unions complexas como `member0..`, enums como STRING, nuláveis como `["T","null"]`); Protobuf lê descriptor set em arquivo ou BINARY e decodifica/codifica o wire format à mão, com `mode` FAILFAST/PERMISSIVE, `emit.default.values`, Timestamp/Duration e campos repetidos/maps vazios quando ausentes. Bytes, tipos e mensagens de erro foram conferidos contra o Spark 4.3.0 com os pacotes oficiais. Descriptors malformados, recursivos ou que expandem além de 100.000 campos são recusados com erro, sem panic. Diferença conhecida: `to_avro` sem schema marca valores literais como nuláveis.

Administração de permissões da plataforma (Unity Catalog do master): grupos aninhados (`account users` = todos), usuários com token pessoal (só o SHA-256 é guardado), perfis admin/writer/reader/custom (grupos `readers`/`writers` com grants padrão em `main`), troca de owner, row filters e column masks (expressões SQL com `current_user()`/`is_account_group_member()`, resolvidas numa sessão confiável e aplicadas antes dos predicados da consulta) e external locations na UI. Sessões Spark Connect de quem não é administrador são restritas: allowlist de relações, comandos, SQL (parser, um comando) e configs, mais uma regra de analyzer que só aceita scans/escritas de tabelas UC e funções embutidas; UDFs, paths, artefatos e criação de tabelas ficam para administradores. Escritas de DataFrame (`insertInto`, `saveAsTable`, `writeTo`) em tabelas UC passaram a funcionar via SQL. Pendentes: storage credentials (o storage usa a credencial de cada nó), UDFs Python para não administradores (exigiria executar o worker isolado, sem as credenciais do servidor), `MERGE` e criação de tabelas por writers, `spark.catalog.*` em sessões restritas e funções Spark-específicas em policies.
