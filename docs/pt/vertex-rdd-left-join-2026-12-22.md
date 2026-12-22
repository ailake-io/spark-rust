# VertexRDD.leftJoin e leftZipJoin — 2026-12-22

`VertexRDD::left_join` recebe pares locais `(VertexId, W)`, corresponde ao overload Spark `leftJoin(RDD)`, e `VertexRDD::left_zip_join` recebe outro `VertexRDD`, correspondendo a `leftZipJoin`. Ambos chamam a função para cada vértice do lado esquerdo, passam `None` quando não há valor à direita, descartam IDs que aparecem somente à direita e mantêm a metadata local de partições do lado esquerdo. Os resultados e callbacks são avaliados sob demanda. O iterador de pares de `left_join` é consumido durante a construção do resultado.

## Validação com Spark 4.3.0

O Docker com Spark 4.3.0 comparou sete casos: valores sobrepostos, IDs externos, lado direito vazio, nenhuma sobreposição, IDs `Long.MinValue`/`Long.MaxValue`, RDD direito com ID duplicado, `VertexRDD` parcial/vazio e lado esquerdo vazio. Os dois métodos preservaram os cinco vértices da esquerda e as três partições declaradas. A execução com duplicata escolheu o valor `8`; Spark não garante qual duplicata vence. O método local escolhe deterministicamente a última ocorrência do iterador, coincidindo com esse caso observado.

Os três testes focados passaram e a suíte completa `engine-graph` passou **91/91**, sem falhas ou ignorados. O teste de laziness verifica que ambos os lados do `leftZipJoin` só são avaliados ao ler o resultado, que entradas em cache são reutilizadas e que o callback roda novamente se o resultado não estiver em cache. `leftJoin` consome o iterador de pares na chamada, mas aguarda a leitura para invocar o callback.

## Limites

Estas APIs operam em mapas locais: não implementam `VertexPartition`, índice/shipping tables, shuffle, scheduling, serialização, recuperação nem execução Hadoop/RDD distribuída. A documentação Scala declara que `leftZipJoin` requer índice compartilhado, mas o oracle Spark4.3.0 aceitou instâncias independentes com a mesma contagem de partições, inclusive conjuntos visíveis de IDs diferentes. Quando as contagens eram 3 e 2, Spark lançou `IllegalArgumentException: Can't zip RDDs with unequal numbers of partitions: List(3, 2)`. Rust faz lookup por `VertexId` e agora devolve `GraphError::VertexRddPartitionCountMismatch` quando as duas contagens locais conhecidas diferem; esse erro ocorre na chamada, antes da action. `None` significa que a contagem local é desconhecida e não permite essa validação.

Fixture: `crates/engine-graph/tests/fixtures/vertex_rdd_left_join_4_3_0.json`. Evidência do oráculo: `target/project_audit/2026-12-22-vertex-rdd-left-join/`. Fonte: [VertexRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
