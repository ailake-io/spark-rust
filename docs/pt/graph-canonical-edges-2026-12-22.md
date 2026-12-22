# `GraphOps.convertToCanonicalEdges` no GraphX — 2026-12-22

`GraphOps.convertToCanonicalEdges` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com os novos métodos `Graph::convert_to_canonical_edges` e `Graph::convert_to_canonical_edges_by` em Rust.

## Resultado

Cada aresta foi reorientada para `(min(srcId, dstId), max(srcId, dstId))`. A variante com merge explícito somou pares repetidos e reversos; self-loops permaneceram self-loops. Rust coincidiu nos pares, atributos de vértices e arestas para IDs negativos e Long extremos. O helper sem merge coincidiu quando não havia colisões, e grafos vazios também coincidiram.

GraphX documenta que a função de merge deve ser comutativa e associativa. O Rust expõe esse caso em `convert_to_canonical_edges_by(merge)`. O helper `convert_to_canonical_edges()` conserva a primeira ocorrência local, como o merge padrão do Spark conserva seu primeiro argumento; quando existem colisões, a ordem de redução do Spark entre partições não é determinística e não se afirma igualdade universal desse valor. A rotina GraphX está em [`GraphOps.convertToCanonicalEdges`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala).

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **58/58 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/CanonicalEdgesReference.scala` e `crates/engine-graph/tests/fixtures/canonical_edges_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-canonical-edges/`.
## Complemento: ciclo de cache

Spark 4.3.0 mantém o cache da origem e retorna as novas coleções de vértices e arestas cacheadas. O lifecycle foi medido e implementado localmente; veja [`graph-structural-cache-lifecycle-2026-12-22.md`](graph-structural-cache-lifecycle-2026-12-22.md).
