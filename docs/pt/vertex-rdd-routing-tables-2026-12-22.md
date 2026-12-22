# VertexRDD routing tables: `withEdges` e `reverseRoutingTables`

Data: 2026-12-22. Referência: Spark 4.3.0 oficial, executado em `apache/spark:4.3.0` via Docker.

## O que foi comparado

A referência construiu um `EdgeRDD` com quatro partições usando `Graph.partitionBy(EdgePartition1D, 4)` e um `VertexRDD` com três partições. Os dados incluem edges paralelas, self-loop, destino ausente, origem ausente e `Long.MinValue`. Foi usado `withEdges`, `reverseRoutingTables`, `filter` e o envio interno de atributos por edge partition. O helper de envio Rust é um diagnóstico local para observar o metadata; Spark mantém esse método privado em GraphX.

Os resultados coincidiram nos três estados examinados:

- Rotas forward: cada vertex ID aparece uma vez por edge partition; flags source/destination são unidas entre edges paralelas e self-loops.
- Rotas invertidas: as flags source/destination trocam, sem mudar os IDs roteados.
- Após filtrar o vértice `2`, a routing table é preservada, mas o atributo desse vértice deixa de ser enviado. O mesmo ocorre com endpoints ausentes do VertexRDD original.

A routing table inclui endpoints sem atributo local: `Long.MinValue` na partição 0 e `99` na partição 3. Eles não aparecem nos blocos de atributos enviados, igual ao `ShippableVertexPartition` do Spark.

## Implementação Rust

`VertexRDD::with_edges` instala uma tabela local por partição de vértice e edge partition, usando o `HashPartitioner` local para colocar cada ID. `reverse_routing_tables` troca as flags sem alterar os valores. `filter`, `map_values`, joins, agregação indexada, `minus` e `diff` preservam esse metadata, como as transformações de `VertexRDDImpl.withPartitionsRDD`.

`VertexRDD::ship_vertex_attributes` expõe o equivalente local observável: seleciona source, destination ou ambos e omite valores filtrados/ausentes. A API retorna erro se não há partições conhecidas, se a routing table não foi criada ou se o índice de edge partition está fora dos limites.

## Validação e limites

O teste focal `vertex_routing_tables` passou 2/2. A suíte completa `engine-graph` passou 106/106, sem falhas ou ignorados; `cargo fmt -p engine-graph -- --check`, `git diff --check` e a integridade dos CSVs também passaram. Ele verifica nove entradas de routing deduplicadas, os payloads forward/reverse, o efeito de `filter`, preservação do metadata em `map_values`, entrada sem partitioner e índice inválido. A referência Scala está em `crates/engine-graph/tests/reference/VertexRoutingTablesReference.scala`; o fixture está em `crates/engine-graph/tests/fixtures/vertex_routing_tables_4_3_0.json`.

A implementação calcula metadata em memória e não executa shuffle, transferência remota, replicação física, scheduler, recuperação de tarefas ou serialização JVM. `VertexRDD::from_map` não tem partitioner; como no contrato GraphX, é necessário aplicar `partitioned_by_hash` antes de `with_edges`.

Evidência do oracle: `target/project_audit/2026-12-22-vertex-routing/spark-partitioned-reference.log` e `spark-routing-flags.log`.

## Fontes Spark 4.3.0

- [`VertexRDD.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala): contrato de `withEdges` e `reverseRoutingTables`.
- [`VertexRDDImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/VertexRDDImpl.scala): preservação da routing table nas transformações.
- [`RoutingTablePartition.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/RoutingTablePartition.scala): flags por edge partition, deduplicação e inversão.
- [`ShippableVertexPartition.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/ShippableVertexPartition.scala): envio de atributos apenas para vértices definidos.
