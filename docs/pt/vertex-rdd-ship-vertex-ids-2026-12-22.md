# `VertexRDD.shipVertexIds` em GraphX local

Data: 2026-12-22. Oracle: Spark 4.3.0 oficial em Docker, local mode, um CPU e 2 GiB.

## Comportamento medido

O oracle construiu um Graph com `EdgePartition1D` em cinco partições e um VertexRDD em três. As edges incluíram duplicatas paralelas, self-loop, `Long.MinValue` e endpoint `99` ausente no VertexRDD. A partição 0 ficou vazia. O método interno `shipVertexIds` foi observado por reflexão, pois Spark o declara privado ao pacote graphx.

| Estado | IDs por edge partition |
| --- | --- |
| Forward | `0:[]`, `1:[3]`, `2:[1,2]`, `3:[1]`, `4:[2,3]` |
| Routing invertido | igual ao forward |
| Depois de filtrar o vertex `2` | `0:[]`, `1:[3]`, `2:[1]`, `3:[1]`, `4:[3]` |
| Uma edge partition vazia | `0:[]` |

Parallel edges não duplicaram o vertex ID. Self-loop também gerou um único ID. IDs em routing sem atributo visível (`Long.MinValue` e `99`) não foram enviados.

## Implementação Rust

`VertexRDD::ship_vertex_ids(edge_partition_id)` retorna os IDs locais visíveis para aquela edge partition, ordenados e deduplicados pelas routing tables existentes. Aplica a mesma regra de visibilidade de `ship_vertex_attributes`: IDs filtrados ou sem atributo são omitidos. Índice inválido e ausência de routing table retornam os erros locais correspondentes.

O teste `vertex_ship_ids` compara os quatro estados acima contra a fixture Spark. Também confirma que os IDs enviados são iguais aos IDs dos blocos completos de atributos.

## Validação e limites

Oracle: `crates/engine-graph/tests/reference/VertexShipIdsReference.scala`. Fixture: `crates/engine-graph/tests/fixtures/vertex_ship_ids_4_3_0.json`. Evidência: `target/project_audit/2026-12-22-vertex-ship-ids/spark-reference.log`.

O método gera a seleção local em memória; não retorna blocos como um RDD nem executa transferência remota, serialização ou scheduling. O tipo local só representa os valores materializados nesta instância.

## Fonte Spark 4.3.0

- [`VertexRDD.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala): API interna `shipVertexIds`.
- [`VertexRDDImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/VertexRDDImpl.scala): delega ao envio de IDs de cada partição local.
- [`ShippableVertexPartition.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/ShippableVertexPartition.scala): remove IDs cujo atributo não está definido.
