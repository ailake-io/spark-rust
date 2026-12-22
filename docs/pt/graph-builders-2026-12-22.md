# Builders GraphX locais — 2026-12-22

Os construtores Spark 4.3.0 `Graph.fromEdges` e `Graph(vertices, edges, defaultVertexAttr)` foram executados em Docker (`local[2]`) e comparados com os construtores locais em Rust.

## Resultado

`Graph::from_edges` cria um vértice com o valor default para cada ID que aparece como endpoint; o grafo vazio não cria vértices. Arestas paralelas, reversas e self-loops são preservados. `Graph::from_vertices_and_edges` também conserva vértices explícitos sem arestas e cria endpoints que faltavam usando o valor default. Os dois casos incluíram `Long.MinValue` como ID de origem e coincidiram com o Spark.

O comportamento de IDs explícitos repetidos não é determinístico no Spark: a documentação do `Graph.apply` diz que um dos valores é escolhido arbitrariamente. Rust mantém a primeira ocorrência para que o resultado local seja estável. Os casos com duplicatas explícitas não fazem parte do teste diferencial.

## Validação e limites

O teste focal passou **1/1** e a suíte `engine-graph` passou **72/72 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. O build usou `target/graph-parity71`.

Referência e fixture: `crates/engine-graph/tests/reference/GraphBuildersReference.scala`, `crates/engine-graph/tests/fixtures/graph_builders_4_3_0.json` e `crates/engine-graph/tests/graph_builders.rs`. O oracle e o log estão em `target/project_audit/2026-12-22-graph-builders/`.

Esses construtores operam em coleções locais; RDD builders, integração com `EdgeRDD`/`VertexRDD`, particionamento distribuído e serialização Spark continuam pendentes. `Graph.fromEdgeTuples` e `uniqueEdges` foram verificados depois; veja [`graph-edge-tuples-2026-12-22.md`](graph-edge-tuples-2026-12-22.md). Os estados iniciais de persistência dos builders também foram medidos; veja [`graph-cache-unpersist-vertices-2026-12-22.md`](graph-cache-unpersist-vertices-2026-12-22.md). Fontes: [`Graph.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala), [`GraphImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala) e [`VertexRDD.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
