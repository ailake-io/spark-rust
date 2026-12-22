# `aggregateMessages` retorna VertexRDD — 2026-12-22

A superfície local anterior de `Graph::aggregate_messages` devolvia `BTreeMap`, enquanto GraphX 4.3.0 devolve `VertexRDD`. Comparei conteúdo, IDs sem mensagem, vazio, cache e partições no Apache Spark 4.3.0 em Docker (`local[2]`).

## Implementação

`aggregate_messages` e `aggregate_messages_with_fields` agora retornam `VertexRDD<M>` local. Entram no resultado apenas vértices que receberam mensagens, como em `VertexRDD.aggregateUsingIndex`. O acesso eager como mapa continua disponível em `aggregate_messages_map` e `aggregate_messages_with_fields_map`.

## Resultado e limite restante

O oracle observou `1:7, 2:78, 3:179` para envios distintos à origem/destino, incluindo a contribuição dupla do self-loop; o vértice isolado sem mensagem foi omitido. Um caso vazio retornou `VertexRDD` vazio. `TripletFields.Src` produziu `1:10, 2:20, 3:30`. Os resultados Spark tinham duas partições e HashPartitioner de duas partições, sem cache.

Os valores e IDs coincidem. `Graph::from_partitioned` carrega a contagem e a routing table locais, que `vertex_rdd` e as duas formas de `aggregate_messages` propagam; a saída pode enviar IDs e atributos por edge partition. Graphs construídos por listas planas continuam com `num_partitions=None` e routing table ausente. A tabela é metadata calculado localmente, sem `HashPartitioner` Spark nem execução distribuída. Detalhes em [`graph-vertex-partition-count-2026-12-22.md`](graph-vertex-partition-count-2026-12-22.md) e [`graph-vertex-routing-2026-12-22.md`](graph-vertex-routing-2026-12-22.md).

## Validação

O teste focal passou **1/1**. A suíte completa de `engine-graph` passou **115/115 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Referência e fixture: `crates/engine-graph/tests/reference/GraphAggregateVertexRDDReference.scala` e `crates/engine-graph/tests/fixtures/graph_aggregate_vertex_rdd_4_3_0.json`; logs em `target/project_audit/2026-12-22-graph-aggregate-vertex-rdd/`.

Contrato observado em [Graph.aggregateMessages no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala) e [VertexRDD.aggregateUsingIndex](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/VertexRDDImpl.scala).
