# `Graph.mapVertices` no GraphX — 2026-12-22

`Graph.mapVertices` do Apache Spark 4.3.0 foi executado em Docker (`local[2]`) e comparado com `Graph::map_vertices` em Rust.

## Resultado

Os resultados coincidiram para mapeamento que mantém o tipo do atributo e para conversão de `i32` em `String`. O mapeamento recebeu também vértices isolados e manteve os IDs, o sentido e a multiplicidade das arestas e seus atributos. Os IDs `Long.MinValue` e `Long.MaxValue` foram preservados. Em grafo vazio, os vértices e arestas continuaram vazios. Não foi necessária mudança de produção.

O contrato de Spark descreve `mapVertices` como transformação dos atributos que mantém a estrutura do grafo ([`Graph.mapVertices` no código Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala)). O resultado atesta as semânticas observáveis locais medidas; execução e reutilização de índices distribuídos de `VertexRDD`, serializers e escalabilidade ainda não são reproduzidas pelo tipo local do engine-graph. `mapEdges` e `mapTriplets` seguem para diferenciais próprios.

## Validação

O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **62/62 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. A primeira invocação do oracle encontrou um erro de inferência no valor default do script Scala antes de executar o teste; o tipo foi corrigido e a execução seguinte produziu a fixture validada.

Referência e fixture permanentes: `crates/engine-graph/tests/reference/MapVerticesReference.scala` e `crates/engine-graph/tests/fixtures/map_vertices_4_3_0.json`. Saída e logs estão em `target/project_audit/2026-12-22-graph-map-vertices/`.
