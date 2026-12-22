# Graus de vértices no GraphX — 2026-12-22

`GraphOps.inDegrees`, `outDegrees` e `degrees` foram executados no Apache Spark 4.3.0 em Docker (`local[2]`) e comparados com `Graph::in_degrees`, `out_degrees` e `degrees` em Rust.

## Resultado

As três visualizações coincidiram em um grafo com arestas paralelas, self-loop, direção inversa, ID extremo e vértices isolados. `inDegrees` e `outDegrees` contam cada incidência em sua direção; `degrees` soma entrada e saída, então um self-loop conta duas vezes. Vértices com grau zero não aparecem nos três resultados. Os grafos vazios também produziram mapas vazios. O código Rust existente já coincidia; nenhuma mudança de produção foi necessária.

O contrato está em [`GraphOps.degrees` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala). Os mapas locais não incluem placement ou agregação distribuída de VertexRDD.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **61/61 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/DegreesReference.scala` e `crates/engine-graph/tests/fixtures/degrees_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-degrees/`.
## Complemento: lifecycle de cache

`inDegrees`, `outDegrees` e `degrees` passam por `aggregateMessages` e cacheiam os vértices da origem, preservando o estado das arestas. Veja [`graph-aggregate-cache-lifecycle-2026-12-22.md`](graph-aggregate-cache-lifecycle-2026-12-22.md).
