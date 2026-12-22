# EdgeRDD.mapValues — 2026-12-22

`EdgeRDD::map_values` transforma o atributo de cada edge usando a edge original como entrada. A operação mantém `src_id` e `dst_id`, a multiplicidade, a ordem local e a colocação de cada edge na partição local. O tipo de atributo pode mudar sem exigir `Clone` do atributo de entrada.

## Validação com Spark 4.3.0

O oráculo executado no container oficial `apache/spark:4.3.0` comparou quatro cenários: edges paralelas e em direções opostas, self-loop e IDs `Long.MinValue`/`Long.MaxValue`; edge única; coleções vazias com duas e quatro partições. A transformação para maiúsculas produziu os mesmos endpoints, atributos e contagem de partições no Rust. O resultado do Spark também registra edges por partição.

O teste focal passou (1/1) e verifica a saída diferencial e a preservação local, por partição, da ordem e dos endpoints.

## Limites

O EdgeRDD local usa vetores de edges e não reproduz RDD lazy, colunas internas, `PartitionStrategy`, replicação de vértices, scheduling, cache distribuído ou propagação de falhas de tarefas. `map_values` executa o callback eagermente no processo Rust.

Fixture: `crates/engine-graph/tests/fixtures/edge_rdd_map_values_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-edge-rdd-map-values/`. Fonte: [EdgeRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/EdgeRDD.scala).
