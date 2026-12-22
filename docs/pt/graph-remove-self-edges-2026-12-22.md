# `GraphOps.removeSelfEdges` no GraphX — 2026-12-22

`GraphOps.removeSelfEdges` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com o novo `Graph::remove_self_edges` em Rust.

## Resultado

O Spark removeu cada aresta cujo `srcId == dstId`, mantendo todos os vértices, demais arestas dirigidas, payloads e paralelas. Rust coincidiu com o resultado. O teste incluiu self-loops em IDs normais e `Long.MinValue`, arestas nas duas direções, paralelas, vértices isolados/extremos e grafo vazio. O método Rust foi adicionado como uma chamada direta a `subgraph` com predicate `src_id != dst_id`.

O contrato e a implementação estão em [`GraphOps.removeSelfEdges` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala). Execução distribuída em EdgeRDD continua fora do motor local.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **57/57 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/RemoveSelfEdgesReference.scala` e `crates/engine-graph/tests/fixtures/remove_self_edges_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-remove-self-edges/`.
## Complemento: ciclo de cache

Como `removeSelfEdges` delega a `subgraph`, Spark 4.3.0 cacheia os vértices da origem, mantém inalterado o estado de cache das arestas e retorna vértices/arestas de saída sem cache. A verificação está em [`graph-structural-cache-lifecycle-2026-12-22.md`](graph-structural-cache-lifecycle-2026-12-22.md).
