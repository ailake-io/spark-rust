# Layout e rotas após canonicalização de Graph — 2026-12-22

## Implementação

`Graph::convert_to_canonical_edges_by` continua usando os pares não direcionados `(min(src,dst), max(src,dst))` para combinar edges. Quando o grafo tem uma contagem local de edge partitions conhecida, o resultado agora reconstrói o layout que a redução por chave do Spark produziria: cada par canônico vai para `HashPartitioner` usando o hash Scala de `(srcId, dstId)`, com módulo não negativo pelo número de edge partitions. O número de partições de vértices é mantido separadamente, e uma nova `VertexRoutingTable` é construída sobre o layout canônico. Desde a entrega144, `Graph::from_partitioned_with_vertex_partitions` permite especificar a contagem de vértices diferente da contagem das edges; o teste 3/4 está em [`graph-independent-partition-counts-2026-12-22.md`](graph-independent-partition-counts-2026-12-22.md).

Graphs construídos por coleções planas continuam sem contagens conhecidas. Nesse caso o código não inventa `defaultParallelism` e deixa layout e routing desconhecidos. Nenhuma execução de shuffle distribuído foi adicionada.

## Verificação Spark 4.3.0

O oracle `local[2]` usou seis edges, incluindo uma paralela e uma reversa, e canonicalizou com soma. Spark produziu quatro edge partitions e manteve quatro vertex partitions. Os pares foram distribuídos assim:

| Edge partition | Edges canônicas `(src,dst,attr)` |
| --- | --- |
| 0 | `(1,2,3)`, `(1,4,6)` |
| 1 | `(1,3,5)` |
| 2 | `(2,3,4)` |
| 3 | `(2,2,3)` |

O teste também compara o shipping de atributos source/destination e confirma que um grafo plano continua sem routing. Um caso particionado vazio mantém quatro partições vazias e tabela de rotas com quatro edge partitions.

O teste focal passou **1/1**. A suíte `engine-graph` passou **118/118 testes em 67 grupos**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Efeitos e saídas estão em `target/project_audit/2026-12-22-graph-canonical-edge-routing/`.

## Limites

O Rust reconstrói localmente o resultado do hash partitioner para uma contagem já conhecida. Não reproduz o shuffle/lazy execution distribuído, a ordem de combinação não determinística do Spark, nem infere o paralelismo padrão de um cluster para graphs planos. Para merges não comutativos, a ordem local não deve ser tratada como equivalente ao Spark.

Fontes: [`GraphOps.scala` do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala), [`GraphImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala) e [`MurmurHash3.scala` do Scala 2.13.18](https://raw.githubusercontent.com/scala/scala/v2.13.18/src/library/scala/util/hashing/MurmurHash3.scala).
