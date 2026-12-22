# HashPartitioner após índices assinados de GraphX — 2026-12-22

`Graph.partitionBy` do Spark 4.3.0 foi medido em Docker (`local[2]`) para casos em que `PartitionStrategy.getPartition` produz um `Int` negativo por overflow com IDs extremos.

## Resultado

O caso `EdgePartition1D(Long.MinValue, 0, 3)` gera o índice bruto `-2`. O Spark não usa esse valor diretamente como array index: `GraphImpl.partitionBy` o passa como chave ao `HashPartitioner`, que aplica `Utils.nonNegativeMod`. O bucket real é `1`. Antes desta entrega, `Graph::partition_by` e `EdgeRDD::from_graph` retornavam `InvalidPartitionAssignment` para esse caso.

Rust agora aplica `rem_euclid` ao índice assinado antes de selecionar o bucket. O oracle verificou as quatro estratégias, com 3 e 5 partições, em 11 arestas envolvendo `Long.MinValue`, `Long.MaxValue`, reversas e extremos combinados. As **88 colocações** coincidiram. A verificação inclui `EdgeRDD::from_graph` para sua estratégia fixa EdgePartition1D. `get_partition` continua expondo o valor bruto assinado do GraphX; o bucket normalizado pertence ao passo de placement.

## Validação e limites

O teste focal `partition_strategies` passou **4/4**, e a suíte completa `engine-graph` passou **74/74 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. O build usou `target/graph-parity71`.

Referência/fixture: `crates/engine-graph/tests/reference/PartitionStrategyHashBucketsReference.scala`, `crates/engine-graph/tests/fixtures/partition_strategy_hash_buckets_4_3_0.json` e o teste em `crates/engine-graph/tests/partition_strategies.rs`. Log e saída original estão em `target/project_audit/2026-12-22-graph-negative-partition-ids/`.

Os buckets continuam armazenados em estruturas locais; scheduler, shuffle, múltiplos executores e recuperação distribuída não foram implementados. Fontes: [`GraphImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala), [`Partitioner.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/Partitioner.scala) e [`Utils.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/util/Utils.scala).
