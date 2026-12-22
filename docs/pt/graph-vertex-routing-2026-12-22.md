# Roteamento local de vértices através de Graph — 2026-12-22

## Implementação

`Graph::from_partitioned` agora reconstrói `VertexRoutingTable` dos edge partitions locais e guarda a tabela junto da contagem de partições de vértices. `Graph::vertex_rdd`, `aggregate_messages` e `aggregate_messages_with_fields` propagam a tabela, então os resultados podem usar `ship_vertex_ids` e `ship_vertex_attributes` por edge partition.

Transformações que mantêm IDs e endpoints preservam as rotas, incluindo mapeamentos de atributos, joins e algoritmos que mantêm as edges. `Graph::reverse` troca flags de origem/destino, mantendo a partição. `subgraph`, `mask` e `group_edges` preservam a routing table da VertexRDD como GraphX; após filtros, entradas podem apontar para edges removidas, mas shipping de atributos ignora vértices sem valor. `convert_to_canonical_edges` reduz por chave e reconstrói o layout; se as contagens locais forem conhecidas, recalcula as rotas sobre as edges canônicas com o hash de par do Spark. O caso foi verificado em [`graph-canonical-edge-routing-2026-12-22.md`](graph-canonical-edge-routing-2026-12-22.md).

`Graph::from_partitioned_with_vertex_partitions` permite que o número de partições da VertexRDD difira do número de edge partitions e constrói as rotas com a contagem de vértices explícita. Spark 4.3.0 manteve 3 vertex partitions e 4 edge partitions em `partitionBy`; detalhe em [`graph-independent-partition-counts-2026-12-22.md`](graph-independent-partition-counts-2026-12-22.md). Graphs criados por construtores planos continuam sem routing table, pois não possuem edge-partition layout explícito. A tabela local não representa um objeto `HashPartitioner` real nem executa shuffle, replicação, transporte remoto, scheduler ou recuperação distribuída.

## Verificação

O teste `graph_aggregate_vertex_rdd` confirma a tabela reconstruída contra `VertexRDD::with_edges(EdgeRDD::from_partitioned(...))`, compara IDs e atributos enviados em cada edge partition e verifica que ambas as formas de agregação retêm as rotas. Também verifica `reverseRoutingTables` pela transformação `Graph::reverse`. A entrega142 acrescentou verificação Spark de que subgraph, mask e groupEdges preservam a tabela e o layout; canonicalização continua sendo a transformação que reconstrói edges.

Os flags e o envio local seguem os casos Spark 4.3.0/Docker medidos em [`vertex-rdd-routing-tables-2026-12-22.md`](vertex-rdd-routing-tables-2026-12-22.md) e [`vertex-rdd-ship-vertex-ids-2026-12-22.md`](vertex-rdd-ship-vertex-ids-2026-12-22.md). O teste focal passou **2/2**, e a suíte `engine-graph` passou **116/116 em 65 grupos**, sem falhas ou ignorados. A entrega142 verificou depois o lifecycle adicional de routing e partição de edge em [`graph-edge-partition-layout-2026-12-22.md`](graph-edge-partition-layout-2026-12-22.md).

O teste e a referência de valores de mensagens ficam em `crates/engine-graph/tests/graph_aggregate_vertex_rdd.rs` e `GraphAggregateVertexRDDReference.scala`; os oráculos das tabelas de rotas ficam em `VertexRoutingTablesReference.scala` e `vertex_routing_tables_4_3_0.json`.

