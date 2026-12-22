# `Graph.groupEdges` no GraphX — 2026-12-22

`Graph.groupEdges` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com `Graph::group_edges` em Rust. Os grafos Spark foram particionados com `RandomVertexCut` usando 1, 2 e 5 partições antes da chamada, como pede a API.

## Resultado

Nos três tamanhos de partição, Spark e Rust produziram os mesmos seis pares dirigidos. A soma combinou arestas paralelas; a direção inversa permaneceu como outro par; self-loop e aresta única foram tratados corretamente. Também coincidiram os IDs `Long.MinValue`/`Long.MaxValue`, atributos dos vértices, uma vértice isolada e o grafo vazio. A combinação usou soma inteira, que é comutativa e associativa. A implementação Rust existente coincidiu; não foi necessário alterar código de produção.

GraphX documenta que o grafo deve passar por `partitionBy` e que a função de merge precisa ser comutativa e associativa. `Graph::group_edges` opera sobre o grafo local e não modela a distribuição dos EdgeRDDs nem a ordem de redução entre partições; o chamador ainda precisa escolher uma função com as propriedades exigidas pelo GraphX. Veja o contrato em [Graph.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala) e a execução em [GraphImpl.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala).

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **53/53 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

O script Scala e a fixture versionada estão em `crates/engine-graph/tests/reference/GroupEdgesReference.scala` e `crates/engine-graph/tests/fixtures/group_edges_4_3_0.json`. Saída, log do Spark e cópia de execução ficam em `target/project_audit/2026-12-22-graph-group-edges/`.
## Complemento: ciclo de cache

O oracle adicional confirmou que `groupEdges` compartilha com a origem o RDD de vértices, enquanto o EdgeRDD do resultado começa sem cache. `cache()` e `unpersistVertices()` no resultado alteram o estado de vértices também observado na origem. Detalhes e os 11 estados medidos: [`graph-structural-cache-lifecycle-2026-12-22.md`](graph-structural-cache-lifecycle-2026-12-22.md).
