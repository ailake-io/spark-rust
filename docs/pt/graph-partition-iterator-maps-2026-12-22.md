# Overloads GraphX de mapeamento por partição — 2026-12-22

As sobrecargas `Graph.mapEdges((pid, iterator) => ...)` e `Graph.mapTriplets((pid, iterator) => ..., TripletFields)` do Spark 4.3.0 foram comparadas com a implementação local em Rust. O oracle foi executado em Docker com Spark 4.3.0 (`local[2]`).

## Resultado

O grafo usou cinco partições. O Spark chamou cada callback cinco vezes, inclusive nas duas partições sem arestas. As outras três continham, respectivamente, três, duas e duas arestas. O callback recebeu os IDs `0..4`; os dados mapeados ficaram nos mesmos partitions e na mesma ordem de endpoint `(srcId, dstId)`. O caso incluiu duas arestas paralelas com os mesmos endpoints, aresta reversa, self-loop e vértices isolados.

Para `mapTriplets`, `TripletFields.Src` expôs o atributo de origem e omitiu o de destino. A API Rust agora oferece `PartitionedGraph::map_edges_by_partition` e `map_triplets_by_partition`, conserva vértices replicados e boundaries das partições e apresenta os valores em ordem lexicográfica por IDs. A ordem de entrada é mantida entre arestas paralelas com os mesmos endpoints.

Spark falha se o iterador de saída tiver tamanho diferente do de entrada: o oracle observou `AssertionError` em `EdgePartition.map`, encapsulado em `SparkException` pelo job. Rust retorna `GraphError::PartitionMapLengthMismatch` com o ID da partição e as quantidades esperada e produzida. Assim, a condição é equivalente, mas o tipo de erro distribuído do Spark não é reproduzido.

## Validação e limites

O teste focal passou **1/1** e a suíte completa de `engine-graph` passou **71/71 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. O build usou `target/graph-parity71`.

Referência e fixture: `crates/engine-graph/tests/reference/PartitionIteratorMapsReference.scala`, `crates/engine-graph/tests/fixtures/partition_iterator_maps_4_3_0.json` e `crates/engine-graph/tests/partition_iterator_maps.rs`. O log e JSON originais do oracle estão em `target/project_audit/2026-12-22-graph-partition-iterator-maps/`.

O resultado permanece local. Callbacks distribuídos, serialização para executores, scheduling, retries, joins de `VertexRDD`, custo de materialização e integração com `EdgeRDD` não são implementados aqui. Fontes Spark: [`GraphImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala), [`EdgePartitionBuilder.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/EdgePartitionBuilder.scala) e [`EdgePartition.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/EdgePartition.scala).
