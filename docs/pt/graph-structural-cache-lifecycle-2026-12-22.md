# Ciclo de cache das operações estruturais GraphX — 2026-12-22

Comparei `subgraph`, `removeSelfEdges`, `groupEdges` e `convertToCanonicalEdges` com Spark 4.3.0 (`local[2]`, Docker). O oracle reinicializa o grafo em cada operação e consulta os estados de vértices/arestas antes e depois. A fixture está em `crates/engine-graph/tests/fixtures/graph_structural_cache_4_3_0.json`; o script Spark está em `crates/engine-graph/tests/reference/GraphStructuralCacheReference.scala`.

## Estados observados

| Operação / momento | Vértices cacheados | Arestas cacheadas |
| --- | ---: | ---: |
| `groupEdges`, origem | não | sim |
| `groupEdges`, resultado | não | não |
| `groupEdges`, após `result.cache()` (origem e resultado) | sim | sim |
| `groupEdges`, após `result.unpersistVertices()` (origem) | não | sim |
| `subgraph`, origem após chamada | sim | sim |
| `subgraph`, resultado | não | não |
| `removeSelfEdges`, origem após chamada | sim | sim |
| `removeSelfEdges`, resultado | não | não |
| `convertToCanonicalEdges`, origem | não | sim |
| `convertToCanonicalEdges`, resultado | sim | sim |

O caminho de `groupEdges` compartilha o RDD de vértices com o resultado, mas cria uma coleção de arestas nova e inicialmente não cacheada. `subgraph` (e `removeSelfEdges`, que delega a ele) cacheia os vértices da origem, preserva o estado anterior das arestas e retorna um grafo com coleções novas, inicialmente não cacheadas. No caso testado, as arestas já estavam cacheadas por `Graph.fromEdges`; veja a verificação com entrada de arestas sem cache em [`graph-transform-cache-lifecycle-2026-12-22.md`](graph-transform-cache-lifecycle-2026-12-22.md). `convertToCanonicalEdges` cria e cacheia ambas as coleções do resultado sem mudar o estado da origem.

## Implementação e validação

As flags de vértices e arestas de `Graph` são handles compartilháveis. `group_edges` agora compartilha o handle de vértices; `subgraph` atualiza a flag de vértices da origem; conversão canônica retorna flags ativas novas. O teste focal cobre também `cache` e `unpersist_vertices` sobre aliases.

A comparação focal passou **1/1 teste**. A suíte `engine-graph` passou **112/112 testes**, em 62 suítes/binários, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Evidência completa (oráculo e log da suíte) em `target/project_audit/2026-12-22-graph-structural-cache/`.

As flags reproduzem o estado observável de cache/persist entre objetos locais que compartilham coleções; não alocam cache físico nem reproduzem StorageLevel, eviction, replicação ou execução distribuída do Spark. Os resultados de grafo continuam locais.
