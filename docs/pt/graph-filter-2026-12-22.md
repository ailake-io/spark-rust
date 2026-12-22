# `GraphOps.filter` no GraphX — 2026-12-22

`GraphOps.filter` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com o novo `Graph::filter` em Rust.

## Gap e implementação

Não havia equivalente local para o operador. O contrato do Spark executa `preprocess`, avalia `epred` e `vpred` sobre o grafo transformado, depois usa `mask` para devolver a estrutura selecionada com os atributos originais. O motor Rust agora implementa essa composição com `Graph::filter(preprocess, edge_predicate, vertex_predicate)`; o edge predicate recebe `EdgeTriplet` e a transformação pode mudar os tipos de atributos.

## Resultado diferencial

Em um caso, o preprocess mudou atributos de vértices e arestas para `String`. Os predicados consultaram esses valores transformados e selecionaram três pares; a saída coincidiu com Spark e manteve os atributos `i32` e payloads do grafo original. Um segundo caso rejeitou todos os vértices e produziu grafo vazio nos dois motores. IDs extremos, self-loop, vértices/arestas filtrados e aresta que só falha no preprocess foram incluídos.

A implementação em Spark está em [`GraphOps.filter`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala): `graph.mask(preprocess(graph).subgraph(epred, vpred))`. O método Rust replica essa composição sobre estruturas locais; execução distribuída, VertexRDD/EdgeRDD e shuffle continuam fora do escopo local.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **56/56 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/GraphFilterReference.scala` e `crates/engine-graph/tests/fixtures/graph_filter_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-filter/`.
## Complemento: ciclo de cache

`filter` cacheia os vértices da entrada passada a `subgraph`, preserva o estado de cache das arestas dessa entrada e retorna coleções finais sem cache via `mask`. Isso também foi medido quando as arestas já estavam sem cache. Veja [`graph-transform-cache-lifecycle-2026-12-22.md`](graph-transform-cache-lifecycle-2026-12-22.md).
