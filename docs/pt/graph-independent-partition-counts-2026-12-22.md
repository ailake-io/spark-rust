# Contagens independentes de partições em Graph — 2026-12-22

## Gap confirmado no Spark 4.3.0

`Graph.partitionBy(EdgePartition1D, 4)` mantém a VertexRDD que já existia no grafo e substitui o layout do EdgeRDD. Com `Graph.fromEdges(sc.parallelize(edges, 3), -1)`, o oracle retorna `vertices=3`, `vertexPartitioner=3`, `edges=4`. `convertToCanonicalEdges` mantém as contagens 3/4 e recalcula a tabela de rotas usando as mesmas partições.

## Implementação local

Adicionei `Graph::from_partitioned_with_vertex_partitions(partitioned, n)`. O método recebe explicitamente a contagem de partições de vértices, preserva o número/layout de edge partitions do `PartitionedGraph`, e constrói `VertexRoutingTable` sobre a combinação. A contagem deve caber em um `Int` positivo, como no Spark; zero ou acima de `i32::MAX` retorna `GraphError::InvalidVertexRddPartitionCount`. `Graph::from_partitioned` continua usando uma contagem igual ao número de edge partitions.

Depois de canonicalizar, o caso explícito 3/4 conserva a contagem de vértices 3, layout de edges 4 e rotas recalculadas com os pares canônicos. O grafo plano continua sem partições conhecidas.

## Verificação

O oracle `apache/spark:4.3.0`, Scala 2.13.18, `local[2]`, comparou source e canonical em layouts 4/4 e 3/4. No caso 3/4, Spark reportou `META|canonical_3x4|vertices=3|vertexPartitioner=3|edges=4`, com o mesmo edge layout/atributos e shipping source/destination esperado. O teste focal cobre contagens, edges por partição, rotas, grafo plano sem metadata e rejeição de contagens inválidas.

Focal **1/1**; suíte `engine-graph` **118/118 em 67 grupos**, zero falhas/ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Logs e fixture: `target/project_audit/2026-12-22-graph-distinct-partition-counts/` e `crates/engine-graph/tests/fixtures/graph_canonical_edge_routing_4_3_0.json`.

O construtor representa metadata/decisões locais. Ele não instancia RDDs Spark, não executa shuffle e não transfere vértices entre processos.
