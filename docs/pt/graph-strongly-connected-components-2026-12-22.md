# `GraphOps.stronglyConnectedComponents` — 2026-12-22

`GraphOps.stronglyConnectedComponents(numIter)` do Apache Spark 4.3.0 foi executado em Docker (`local[2]`) e comparado a `Graph::strongly_connected_components` em Rust.

## Resultado e implementação

Os resultados coincidiram com `numIter` 1, 2, 5 e 10. O grafo continha dois ciclos direcionados, um caminho entre as SCCs, source e sink, vértice isolado, self-loop, aresta paralela e conexão entre `Long.MinValue` e `Long.MaxValue`. Em uma rodada, os IDs ainda não finalizados permanecem os IDs originais; com duas rodadas, a primeira SCC é finalizada; com cinco, ambas recebem o menor ID de cada SCC. As arestas e atributos foram preservados. O grafo vazio também coincidiu.

A implementação local reproduz as fases de remoção de vértices finalizados/sources/sinks, propagação de cores por arestas de saída e alcance reverso no mesmo color. A medição revelou que um vértice que vira source ou sink depois de outra SCC ser removida volta ao próprio ID; a implementação foi ajustada para acompanhar essa regra de GraphX.

Para `numIter = 0`, a mensagem Rust coincide com Spark (`requirement failed: Number of iterations must be greater than 0, but got 0`); a classe de erro Rust difere da `IllegalArgumentException` JVM. O algoritmo roda localmente; o scheduler, Pregel, VertexRDD/EdgeRDD distribuídos e recuperação do Spark não são reproduzidos ([fonte Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/lib/StronglyConnectedComponents.scala), [GraphOps](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala)).

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **67/67 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/StronglyConnectedComponentsReference.scala` e `crates/engine-graph/tests/fixtures/strongly_connected_components_4_3_0.json`. Saída, logs e probe Pregel estão em `target/project_audit/2026-12-22-graph-scc/`.


## Reteste em 2026-12-22

A suíte completa `engine-graph` passou novamente com 104 testes, zero falhas e zero ignorados; o teste focal SCC passou 1/1. O inventário recebeu a linha 144 que faltava e o resumo GraphOps foi alinhado ao teste existente. O algoritmo de produção não precisou de alteração.
