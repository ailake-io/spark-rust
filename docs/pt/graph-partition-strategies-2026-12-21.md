# Particionamento GraphX no motor Rust — 2026-12-21

O `engine-graph` agora implementa as quatro estratégias de atribuição de arestas do Apache Spark4.3.0: EdgePartition1D, EdgePartition2D, RandomVertexCut e CanonicalRandomVertexCut. `Graph::partition_by` usa a estratégia escolhida para mover as arestas entre partições locais e replicar seus vértices de extremidade. `EdgeRDD::from_partitioned` preserva essa organização.

## Correção do caminho existente

A fórmula anterior de EdgePartition1D usava48271 e um módulo intermediário Int.MaxValue; isso não corresponde ao Spark. O corpus antigo com três partições não detectava a divergência. Por exemplo, src=1,numParts=5 dava1 no Rust e2 no Spark. A fórmula foi corrigida para multiplicação Long com overflow por1125899906842597, abs Long do Java e módulo pelo número de partições.

A nova API `get_partition(src,dst,n)` retorna o índice assinado do Spark. A conveniência antiga `edge_partition(src,n)` foi preservada para EdgePartition1D; as outras estratégias exigem o destino. O hash dos dois VertexId nas estratégias RandomVertexCut foi implementado em Rust segundo Tuple2[Long,Long] da Scala2.13, inclusive igualdade numérica e operações de32bits com overflow.

Long.MIN_VALUE pode produzir índice negativo no próprio Spark, pois o abs do Java preserva esse valor extremo. `get_partition` mantém o resultado assinado; a montagem de um grafo rejeita atribuições inválidas com GraphError, evitando indexar um vetor por um número negativo. As classes de erro Java não são reproduzidas por essa API Rust.

## Validação

O gerador Java em `crates/engine-graph/tests/reference/GraphPartitionReference.java` chama as classes reais do jar spark-graphx_2.13-4.3.0.jar em Docker. Não reimplementa as fórmulas de referência. O fixture `tests/fixtures/graphx_partitions_4_3_0.csv` contém12.672 comparações: quatro estratégias, IDs negativos/zero/extremos de32/64bits e pares pseudoaleatórios,11 contagens de partições (quadradas e não quadradas).

Todos os resultados Rust coincidiram com o fixture. Três testes novos verificam o corpus, a movimentação efetiva de cada ocorrência de aresta/replicação de endpoints, a correção1D e a rejeição de contagens/atribuições inválidas. Os18 testes existentes da crate também passaram: **21 testes, zero falhas/ignorados**. As12.672 comparações são casos de dados de um teste, não12.672 testes independentes.

Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`. O target isolado evitou bloquear os builds do Claude e acrescentou aproximadamente105MiB ao target total, mantendo-o abaixo de150GB. Não foram recompilados SQL/Connect nem alterados seus arquivos.

## Gaps restantes

Isto fecha a atribuição de arestas no corpus e sua aplicação às estruturas Rust locais. Não implementa scheduler GraphX distribuído, shuffle, colocação em múltiplos workers, mensagens de Pregel distribuídas, recuperação de tarefas, replicação remota ou serialização JVM de RDDs. Atualização da entrega72: a atribuição de vértices por HashPartitioner e a colocação local de isolados foram corrigidas e verificadas em1.450 casos adicionais; ver graph-vertex-hash-partitioner-2026-12-21.md. O runtime distribuído de VertexRDD continua pendente.

O motor executa integralmente essas estratégias em Rust. A JVM foi usada somente como oráculo de testes; funcionalidades cuja implementação depende do plugin JVM continuam para o final, conforme instrução do usuário. Evidências adicionais em `target/project_audit/2026-12-21-graph-partitions/`.

## Correção do bucket para índices assinados — entrega108

O valor assinado de `get_partition` não é diretamente o ID do partition de `Graph.partitionBy`. O Spark usa esse valor como chave de um `HashPartitioner`, que aplica `Utils.nonNegativeMod`; assim, o caso `Long.MinValue→0`, `EdgePartition1D`, `numPartitions=3` retorna índice bruto `-2`, mas cai no bucket `1`. A montagem local agora aplica `rem_euclid` ao índice bruto, em vez de rejeitá-lo.

O oráculo Spark4.3.0/Docker confirmou o bucket real para quatro estratégias, 3 e 5 partições e 11 arestas com `Long.MinValue`, `Long.MaxValue` e pares reversos. As 88 colocações coincidiram; `EdgeRDD::from_graph` também foi verificado para EdgePartition1D. O teste focal de partições passou **4/4** e a suíte `engine-graph` passou **74/74**. Fonte: [`GraphImpl.partitionBy`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala), [`HashPartitioner`](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/Partitioner.scala) e [`Utils.nonNegativeMod`](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/util/Utils.scala). Ver `docs/pt/graph-negative-partition-hash-2026-12-22.md` para a comparação completa.
