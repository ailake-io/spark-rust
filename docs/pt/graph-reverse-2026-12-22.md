# `Graph.reverse` no GraphX — 2026-12-22

`Graph.reverse` do Apache Spark 4.3.0 foi executado em Docker (`local[2]`) e comparado com `Graph::reverse` em Rust.

## Resultado

Os resultados coincidiram: cada aresta teve origem e destino trocados; os atributos das arestas e dos vértices permaneceram iguais. A multiplicidade das paralelas foi mantida, e self-loop permaneceu self-loop. O caso incluiu vértice isolado, `Long.MinValue`, `Long.MaxValue` e um grafo vazio. Não foi necessária mudança de produção.

A validação compara a multiconjunto de arestas, sem exigir ordem global do RDD. O runtime local mantém uma sequência de arestas, enquanto GraphX usa EdgeRDD distribuído ([`Graph.reverse` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala)).

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **66/66 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/GraphReverseReference.scala` e `crates/engine-graph/tests/fixtures/graph_reverse_4_3_0.json`. Saída e logs estão em `target/project_audit/2026-12-22-graph-reverse/`.
## Complemento: ciclo de cache

`reverse` retorna coleções com flags novas, inicialmente sem cache; `cache()` e `unpersistVertices()` no resultado não afetam a origem. Detalhes: [`graph-transform-cache-lifecycle-2026-12-22.md`](graph-transform-cache-lifecycle-2026-12-22.md).
