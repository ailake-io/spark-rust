# EdgeRDD.innerJoin — 2026-12-22

`EdgeRDD::inner_join` agora corresponde edges pela chave direcionada `(src_id, dst_id)`, chama o callback com os atributos dos dois lados e preserva cada edge correspondente do lado esquerdo. Arestas paralelas da esquerda permanecem separadas. Para duplicatas da mesma chave à direita, Rust usa a primeira ocorrência; o Spark não documenta um vencedor e escolheu a primeira nos casos medidos.

## Validação com Spark 4.3.0

O oracle usou `EdgePartition1D` nos dois lados e comparou seis casos: duplicatas paralelas dos dois lados, reversa/self-loop, edge somente à esquerda/direita, entrada direita vazia, nenhuma sobreposição, esquerda vazia e `Long.MinValue`/`Long.MaxValue`. O resultado tinha duas edges para duas duplicatas à esquerda e três duplicatas à direita, ambas com o primeiro atributo direito observado. As saídas e as três partições coincidiram.

Com contagens 3 e 2, Spark lançou `IllegalArgumentException: Can't zip RDDs with unequal numbers of partitions: List(3, 2)`. Rust devolve `GraphError::EdgeRddPartitionCountMismatch` com a mesma mensagem. O teste focado passou (1/1).

## Limites

As duas entradas precisam usar partição de edges alinhada. `EdgeRDD` local guarda vetores de partição, mas não guarda a estratégia GraphX; o método não consegue verificar se os dois lados usaram a mesma estratégia. A operação é eager e local; não há `EdgePartition` columnar, shuffle, routing, scheduling nem recovery distribuídos.

Fixture: `crates/engine-graph/tests/fixtures/edge_rdd_inner_join_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-edge-rdd-inner-join/`. Fonte: [EdgeRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/EdgeRDD.scala).
