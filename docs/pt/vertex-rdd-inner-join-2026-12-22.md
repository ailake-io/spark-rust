# VertexRDD.innerJoin e innerZipJoin — 2026-12-22

`VertexRDD::inner_join` recebe pares locais `(VertexId, W)` e corresponde ao overload Spark `innerJoin(RDD)`. `VertexRDD::inner_zip_join` recebe outro `VertexRDD` e corresponde a `innerZipJoin`. Os dois retornam apenas IDs presentes nos dois lados, aplicam o callback aos matches, mantêm a metadata local de partições da esquerda e deixam a avaliação e o callback lazy. O iterador local de pares em `inner_join` é consumido quando a transformação é criada.

## Validação com Spark 4.3.0

O Docker comparou sete casos: sobreposição parcial com IDs extras e extremos `Long`, RDD direito vazio, nenhuma sobreposição, ID duplicado à direita, `VertexRDD` parcial e vazio, e lado esquerdo vazio. Os resultados e três partições coincidiram. Na duplicata, o oráculo escolheu o valor `8`; Spark documenta que a escolha é arbitrária. A implementação local escolhe deterministicamente a última ocorrência do iterador, igual ao resultado observado.

Os três testes focados passaram e a suíte completa `engine-graph` passou **94/94**, sem falhas ou ignorados. Os testes de laziness verificam que a entrada de pares é consumida durante a chamada, mas o callback só roda quando há leitura e somente para IDs comuns. `innerZipJoin` avalia as entradas sob demanda e reutiliza caches dos pais; o resultado não cacheado roda os callbacks novamente em outra leitura.

## Limites

A documentação Scala declara que `innerZipJoin` requer índice compartilhado, mas o oracle Spark4.3.0 aceitou instâncias independentes e conjuntos de IDs diferentes quando ambas tinham três partições. Com três contra duas partições, Spark lançou `IllegalArgumentException: Can't zip RDDs with unequal numbers of partitions: List(3, 2)`. Rust faz lookup por `VertexId` e agora devolve `GraphError::VertexRddPartitionCountMismatch` para contagens locais conhecidas e diferentes; o erro ocorre na chamada, antes da action. `None` representa contagem desconhecida. Os overloads Rust seguem locais, sem `VertexPartition`, shuffle, scheduling, serialização ou recuperação.

Fixture: `crates/engine-graph/tests/fixtures/vertex_rdd_inner_join_4_3_0.json`. Evidência do oráculo: `target/project_audit/2026-12-22-vertex-rdd-inner-join/`. Fonte: [VertexRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
