# Contagem de vértices e arestas no GraphX — 2026-12-22

`GraphOps.numVertices` e `GraphOps.numEdges` do Apache Spark 4.3.0 foram executados em Docker (`local[2]`) e comparados com `Graph::num_vertices` e `Graph::num_edges` em Rust.

## Resultado

Um grafo com seis vértices, incluindo um isolado, e cinco arestas, incluindo paralelas e self-loop, retornou `6` e `5` nos dois motores. `Long.MinValue` e `Long.MaxValue` não alteraram a contagem. O grafo vazio retornou `0` para as duas operações. Os nomes locais `vertex_count` e `edge_count` continuam disponíveis e compartilham a mesma implementação.

Spark retorna `Long` após contagem distribuída das RDDs; Rust retorna `usize` e lê estruturas locais materializadas. Os valores observáveis dos casos medidos coincidiram; a ação distribuída e o tipo numérico da assinatura não são idênticos ([`GraphOps.numVertices` e `numEdges` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala)).

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **65/65 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/GraphCountsReference.scala` e `crates/engine-graph/tests/fixtures/graph_counts_4_3_0.json`. Saída e logs estão em `target/project_audit/2026-12-22-graph-counts/`.
