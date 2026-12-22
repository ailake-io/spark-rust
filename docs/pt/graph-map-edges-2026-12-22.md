# `Graph.mapEdges` no GraphX — 2026-12-22

A sobrecarga por aresta de `Graph.mapEdges` do Apache Spark 4.3.0 foi executada em Docker (`local[2]`) e comparada com `Graph::map_edges` em Rust.

## Resultado

Os resultados coincidiram para mapeamento `i32` → `i32` e para conversão `i32` → `String`. Os vértices e seus atributos permaneceram iguais; IDs e endpoints das arestas, direção, paralelas e self-loop foram preservados enquanto os atributos foram mapeados. O caso incluiu um vértice isolado, `Long.MinValue`, `Long.MaxValue` e um grafo vazio. Não foi necessária mudança de produção.

O overload com ID da partição e iterador também foi implementado localmente em `PartitionedGraph::map_edges_by_partition`. O callback recebe partições vazias, vê as arestas ordenadas por `(src_id, dst_id)` e precisa retornar exatamente um atributo por entrada. O payload é emprestado, e partições, vértices replicados e endpoints são mantidos. A validação diferencial dessa sobrecarga está em `docs/pt/graph-partition-iterator-maps-2026-12-22.md`. Execução distribuída, serialização e propagação de falhas do Spark continuam fora do runtime local.

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **63/63 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. As duas primeiras invocações do oracle falharam durante compilação Scala por inferência ambígua na sobrecarga; tipos explícitos em `Edge[Int]` corrigiram o script, e a execução Spark seguinte gerou a fixture validada.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/MapEdgesReference.scala` e `crates/engine-graph/tests/fixtures/map_edges_4_3_0.json`. Saída e logs estão em `target/project_audit/2026-12-22-graph-map-edges/`.
