# `Graph.mapTriplets` no GraphX — 2026-12-22

A sobrecarga padrão de `Graph.mapTriplets` do Apache Spark 4.3.0, que usa `TripletFields.All`, foi executada em Docker (`local[2]`) e comparada com `Graph::map_triplets` em Rust.

## Resultado

Os resultados coincidiram para mapeamento `i32` → `i32` e para conversão `i32` → `String`. A função recebeu IDs e atributos dos vértices de origem e destino, além do atributo da aresta. Vértices e atributos de vértice não mudaram; endpoints, direção, arestas paralelas e self-loop foram preservados. O caso incluiu vértice isolado, `Long.MinValue`, `Long.MaxValue` e grafo vazio. Nenhuma mudança de produção foi necessária.

A API local ainda não oferece as sobrecargas de Spark que selecionam campos com `TripletFields` ou processam um iterador por partição. A paridade medida cobre a sobrecarga funcional por triplet com `TripletFields.All` ([`Graph.mapTriplets` no código Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala)).

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **64/64 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. A primeira invocação do oracle parou na compilação Scala por inferência da sobrecarga no caso vazio; anotamos o parâmetro como `EdgeTriplet[Int, Int]` e a execução Spark seguinte gerou a fixture validada.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/MapTripletsReference.scala` e `crates/engine-graph/tests/fixtures/map_triplets_4_3_0.json`. Saída e logs estão em `target/project_audit/2026-12-22-graph-map-triplets/`.
