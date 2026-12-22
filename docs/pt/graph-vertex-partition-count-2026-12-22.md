# Partições e rotas de vértices ao redor de Graph — 2026-12-22

Fechei a parte de contagem de partições que faltava nos resultados de `aggregateMessages`. O Spark 4.3.0 retornou `VertexRDD` com duas partições e `HashPartitioner(2)` no caso de referência; o Rust anterior retornava `num_partitions=None` para qualquer `Graph`.

## Implementação

`Graph::from_partitioned` reconstitui as coleções locais, registra a contagem de partições, guarda o ID de partição de cada edge e reconstrói `VertexRoutingTable`. `Graph::edge_rdd(n)` devolve o layout original quando `n` coincide; mapeamentos, reverse, subgraph, mask e groupEdges preservam a colocação. `Graph::reverse` inverte flags source/destination. `vertex_rdd`, `aggregate_messages` e `aggregate_messages_with_fields` expõem a tabela. Subgraph, mask e groupEdges mantêm a tabela original; `convert_to_canonical_edges` reconstrói o layout com hash de pares canônicos e recalcula a rota quando as contagens são conhecidas. Um `Graph` construído diretamente por `from_edges`, `from_vertices_and_edges` ou `try_new` continua com partição desconhecida e sem rota, pois recebe coleções planas. Detalhes e teste diferencial em [`graph-canonical-edge-routing-2026-12-22.md`](graph-canonical-edge-routing-2026-12-22.md).

## Validação e limite restante

No diferencial Spark 4.3.0, duas partições na VertexRDD de entrada produziram duas partições e `HashPartitioner(2)` na saída de mensagens. Rust reconstruído de `PartitionedGraph` expõe duas partições, rotas equivalentes às de `VertexRDD::with_edges` e envio dos IDs/atributos esperados; a saída de mensagens conserva as rotas. O oracle de quatro edge partitions confirmou que reverse, subgraph, mask e groupEdges mantêm as partições e o metadata GraphX. Detalhes em [`vertex-rdd-routing-tables-2026-12-22.md`](vertex-rdd-routing-tables-2026-12-22.md), [`graph-vertex-routing-2026-12-22.md`](graph-vertex-routing-2026-12-22.md) e [`graph-edge-partition-layout-2026-12-22.md`](graph-edge-partition-layout-2026-12-22.md).

O `Graph` local guarda contagem, edge partition IDs e routing table quando recebe um `PartitionedGraph`; não guarda um objeto `HashPartitioner` Spark. Construtores planos não têm contagem, layout nem rota. Transporte/distribuição continuam fora do motor local.

A suíte `engine-graph` passou **117/117 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Teste e referência de valores em `crates/engine-graph/tests/graph_aggregate_vertex_rdd.rs` e `GraphAggregateVertexRDDReference.scala`; evidência das agregações em `target/project_audit/2026-12-22-graph-aggregate-vertex-rdd/`, das rotas em `target/project_audit/2026-12-22-vertex-routing/` e do layout em `target/project_audit/2026-12-22-graph-edge-partition-layout/`.
