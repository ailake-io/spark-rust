# `Graph.mapEdges` no GraphX — 2026-12-22

A sobrecarga por aresta de `Graph.mapEdges` do Apache Spark 4.3.0 foi executada em Docker (`local[2]`) e comparada com `Graph::map_edges` em Rust.

## Resultado

Os resultados coincidiram para mapeamento `i32` → `i32` e para conversão `i32` → `String`. Os vértices e seus atributos permaneceram iguais; IDs e endpoints das arestas, direção, paralelas e self-loop foram preservados enquanto os atributos foram mapeados. O caso incluiu um vértice isolado, `Long.MinValue`, `Long.MaxValue` e um grafo vazio. Não foi necessária mudança de produção.

O Spark também oferece uma sobrecarga que recebe identificador da partição e iterador de arestas; a API local `map_edges` só aceita uma função por aresta. Portanto, a paridade medida é da sobrecarga por aresta, e o variant por partição continua pendente ([`Graph.mapEdges` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala)).

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **63/63 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. As duas primeiras invocações do oracle falharam durante compilação Scala por inferência ambígua na sobrecarga; tipos explícitos em `Edge[Int]` corrigiram o script, e a execução Spark seguinte gerou a fixture validada.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/MapEdgesReference.scala` e `crates/engine-graph/tests/fixtures/map_edges_4_3_0.json`. Saída e logs estão em `target/project_audit/2026-12-22-graph-map-edges/`.
