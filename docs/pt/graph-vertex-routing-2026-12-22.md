# Roteamento local de vértices através de Graph — 2026-12-22

## Implementação

`Graph::from_partitioned` agora reconstrói `VertexRoutingTable` dos edge partitions locais e guarda a tabela junto da contagem de partições de vértices. `Graph::vertex_rdd`, `aggregate_messages` e `aggregate_messages_with_fields` propagam a tabela, então os resultados podem usar `ship_vertex_ids` e `ship_vertex_attributes` por edge partition.

Transformações que mantêm IDs e endpoints preservam as rotas, incluindo mapeamentos de atributos, joins e algoritmos que mantêm a lista de edges. `Graph::reverse` troca flags de origem/destino, mantendo os IDs e a partição da rota. `subgraph`, `mask`, `group_edges` e `convert_to_canonical_edges` descartam as rotas porque alteram edges ou colocação.

Graphs criados por construtores planos continuam sem routing table, pois não possuem edge-partition layout explícito. A tabela local não representa um objeto `HashPartitioner` real nem executa shuffle, replicação, transporte remoto, scheduler ou recuperação distribuída.

## Verificação

O teste `graph_aggregate_vertex_rdd` confirma a tabela reconstruída contra `VertexRDD::with_edges(EdgeRDD::from_partitioned(...))`, compara IDs e atributos enviados em cada edge partition e verifica que ambas as formas de agregação retêm as rotas. Também verifica `reverseRoutingTables` pela transformação `Graph::reverse`, preservação em `map_edges` e descarte pelas transformações estruturais.

Os flags e o envio local seguem os casos Spark 4.3.0/Docker já medidos em [`vertex-rdd-routing-tables-2026-12-22.md`](vertex-rdd-routing-tables-2026-12-22.md) e [`vertex-rdd-ship-vertex-ids-2026-12-22.md`](vertex-rdd-ship-vertex-ids-2026-12-22.md). O teste focal passou **2/2**, e a suíte `engine-graph` passou **116/116 em 65 grupos**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Log completo em `target/project_audit/2026-12-22-graph-vertex-routing/cargo-test.log`.

O teste e a referência de valores de mensagens ficam em `crates/engine-graph/tests/graph_aggregate_vertex_rdd.rs` e `GraphAggregateVertexRDDReference.scala`; os oráculos das tabelas de rotas ficam em `VertexRoutingTablesReference.scala` e `vertex_routing_tables_4_3_0.json`.

