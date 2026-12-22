# Ciclo de cache de reverse, mask e filter GraphX — 2026-12-22

Comparei `Graph.reverse`, `Graph.mask` e `GraphOps.filter` com Spark 4.3.0 em Docker (`local[2]`). O oracle também usou um grafo cujas arestas começam sem cache, criado com `mapEdges`, para distinguir estado anterior de efeitos da chamada. A referência e fixture estão em `crates/engine-graph/tests/reference/GraphTransformCacheReference.scala` e `crates/engine-graph/tests/fixtures/graph_transform_cache_4_3_0.json`.

## Resultados

- `reverse` não altera a origem; o resultado começa com vértices e arestas sem cache. Chamar `cache()` no resultado marca apenas suas coleções; `unpersistVertices()` também não afeta a origem.
- `mask` cria novas coleções sem cache. A origem e o grafo de máscara não compartilham as novas flags: `cache()`/`unpersistVertices()` no resultado não muda nenhum deles.
- `filter` usa `preprocess(graph).subgraph(...).mask(...)`. `subgraph` marca os vértices da entrada de preprocess; conserva sem mudança o estado anterior das arestas. O resultado final de `mask` começa sem cache. Com `Graph.fromEdges`, as arestas da origem já estavam cacheadas; com entrada produzida por `mapEdges`, elas continuaram sem cache.

A última medição corrige uma generalização feita no relatório anterior: no caso de `subgraph` e `removeSelfEdges`, apenas o RDD de vértices é cacheado pela operação; o estado das arestas é preservado. No fixture anterior, as arestas eram true por causa do construtor `Graph.fromEdges`, não por efeito de `subgraph`.

## Implementação e validação

A implementação Rust já reproduzia esses caminhos, incluindo handles de cache isolados para `reverse`/`mask` e compartilhamento da flag de vértices ao executar `subgraph`. Nenhuma mudança de produção foi necessária. Foi adicionado um teste focal com 20 estados, incluindo aliases após cache/unpersist e caminhos com arestas sem cache.

O teste focal passou **1/1**. A suíte completa de `engine-graph` passou **113/113 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Logs e evidência do oracle estão em `target/project_audit/2026-12-22-graph-transform-cache-lifecycle/`.

As flags correspondem apenas ao estado de cache observável; continuam sem materializar StorageLevel físico, RDDs ou execução distribuída.
