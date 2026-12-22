# Partições e rotas de vértices ao redor de Graph — 2026-12-22

Fechei a parte de contagem de partições que faltava nos resultados de `aggregateMessages`. O Spark 4.3.0 retornou `VertexRDD` com duas partições e `HashPartitioner(2)` no caso de referência; o Rust anterior retornava `num_partitions=None` para qualquer `Graph`.

## Implementação

`Graph::from_partitioned` reconstitui as coleções locais, registra a quantidade de partições e reconstrói `VertexRoutingTable` dos edge partitions. Transformações que preservam IDs e endpoints mantêm esse metadata; `Graph::reverse` inverte os flags source/destination. `vertex_rdd`, `aggregate_messages` e `aggregate_messages_with_fields` expõem a tabela. `subgraph`, `mask`, `group_edges` e `convert_to_canonical_edges` limpam rotas porque alteram edges ou colocação. Um `Graph` construído diretamente por `from_edges`, `from_vertices_and_edges` ou `try_new` continua com partição desconhecida e sem rota, pois recebe coleções planas.

## Validação e limite restante

No diferencial de Spark 4.3.0, duas partições na VertexRDD de entrada produziram duas partições e `HashPartitioner(2)` na saída de mensagens. Rust reconstruído de `PartitionedGraph` expõe duas partições, rotas equivalentes às de `VertexRDD::with_edges` e envio dos IDs/atributos esperados; a saída de mensagens conserva as rotas. O lifecycle de flags e shipping da routing table foi medido contra Spark 4.3.0/Docker em [`vertex-rdd-routing-tables-2026-12-22.md`](vertex-rdd-routing-tables-2026-12-22.md). O caso de composição Graph→VertexRDD/aggregateMessages está em [`graph-vertex-routing-2026-12-22.md`](graph-vertex-routing-2026-12-22.md).

O `Graph` local guarda apenas a contagem e a routing table derivável quando recebe um `PartitionedGraph`; não guarda um objeto `HashPartitioner` Spark. Construtores planos não têm contagem nem rota. Transporte/distribuição continuam fora do motor local.

A suíte `engine-graph` passou **116/116 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Teste e referência de valores em `crates/engine-graph/tests/graph_aggregate_vertex_rdd.rs` e `GraphAggregateVertexRDDReference.scala`; evidência das agregações em `target/project_audit/2026-12-22-graph-aggregate-vertex-rdd/` e das rotas em `target/project_audit/2026-12-22-vertex-routing/`.
