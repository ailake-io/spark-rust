# EdgeRDD.reverse — 2026-12-22

`EdgeRDD::reverse` inverte `src_id` e `dst_id` em cada edge, sem alterar o atributo. Preserva a ordem e multiplicidade dentro das partições locais, incluindo self-loops e edges paralelas, e mantém a contagem de partições.

## Validação com Spark 4.3.0

O oracle comparou quatro casos: direções opostas, paralelas, self-loop e IDs `Long.MinValue`/`Long.MaxValue`; edges vazias com três e duas partições; e uma edge isolada com uma partição. Os IDs/payloads e contagem de partições coincidiram.

O teste focado passou (1/1). A inversão não reordena ou agrupa edges; ela mantém o payload no edge invertido correspondente.

## Limites

O EdgeRDD local mantém somente vetores de partição; não guarda `PartitionStrategy`, routing tables, partições colunares, replicação de vértices ou scheduling Spark. A operação é local e eager.

Fixture: `crates/engine-graph/tests/fixtures/edge_rdd_reverse_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-edge-rdd-reverse/`. Fonte: [EdgeRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/EdgeRDD.scala).
