# Partições de vértices ao redor de Graph — 2026-12-22

Fechei a parte de contagem de partições que faltava nos resultados de `aggregateMessages`. O Spark 4.3.0 retornou `VertexRDD` com duas partições e `HashPartitioner(2)` no caso de referência; o Rust anterior retornava `num_partitions=None` para qualquer `Graph`.

## Implementação

`Graph::from_partitioned` agora reconstitui as coleções locais e registra a quantidade de partições de vértices. Transformações Graph que preservam as coleções mantêm esse número, `Graph::vertex_rdd` o expõe, e `aggregate_messages`/`aggregate_messages_with_fields` o propagam ao `VertexRDD` de saída. Um `Graph` construído diretamente por `from_edges`, `from_vertices_and_edges` ou `try_new` continua com partição desconhecida porque esses construtores recebem coleções planas.

## Validação e limite restante

No diferencial de Spark 4.3.0, duas partições na VertexRDD de entrada produziram duas partições e `HashPartitioner(2)` na saída de mensagens. Rust reconstruído de `PartitionedGraph` também expõe duas partições; o teste confirma valores de mensagens, mesma contagem após `map_vertices` e contagem herdada pelo resultado `VertexRDD`.

O `Graph` local ainda não armazena o `HashPartitioner` nem a routing table GraphX. Assim, `VertexRDD::routing_table()` continua `None` nesse caminho, e graphs de construtores planos não têm número de partições. Transporte/distribuição continuam fora do motor local.

A suíte `engine-graph` passou **116/116 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Teste e referência de valores em `crates/engine-graph/tests/graph_aggregate_vertex_rdd.rs` e `GraphAggregateVertexRDDReference.scala`; evidência em `target/project_audit/2026-12-22-graph-aggregate-vertex-rdd/`.
