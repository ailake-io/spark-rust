# `Graph.subgraph` no GraphX — 2026-12-22

`Graph.subgraph` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com `Graph::subgraph` em Rust.

## Gap encontrado e corrigido

O método Rust anterior recebia primeiro o filtro de vértices e depois um filtro que via apenas `Edge<E>`. GraphX recebe primeiro `epred`, com um `EdgeTriplet` que inclui atributos de origem/destino e da aresta, e depois `vpred`. O predicado antigo não conseguia filtrar uma aresta pelo atributo de seus extremos, então havia uma diferença real de API e semântica.

`Graph::subgraph` agora usa a ordem GraphX e passa `EdgeTriplet` ao predicado de aresta. O operador mantém só as arestas aceitas cujos dois extremos sobreviveram ao filtro de vértices. O antigo comportamento edge-only continua disponível como `subgraph_by_edge(vertex_predicate, edge_predicate)`; callers da assinatura antiga devem renomear a chamada para esse helper ou migrar para `subgraph(edge_predicate, vertex_predicate)`. O projeto não tinha outros callers internos.

## Resultado diferencial

Spark e Rust coincidiram em três resultados: predicados simultâneos que consultam atributos de ambos os extremos, apenas filtro de vértices (arestas induzidas) e rejeição de todos os vértices. Foram incluídos self-loops, arestas em ambas direções, IDs negativos e `Long.MinValue`/`Long.MaxValue`, vértice isolado, e extremos que falham somente um dos predicados. A implementação anterior não representava o predicado de tripletas; com a API corrigida, os resultados coincidem.

O contrato de GraphX está em [Graph.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala); a filtragem concreta está em [GraphImpl.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala). Execução distribuída e filtragem por partição EdgeRDD continuam fora do motor local.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **54/54 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/SubgraphReference.scala` e `crates/engine-graph/tests/fixtures/subgraph_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-subgraph/`.
## Complemento: ciclo de cache

A consulta adicional do StorageLevel confirmou que a chamada cacheia os vértices da origem e preserva o estado anterior das arestas; as novas coleções do resultado começam sem cache. A amostra inicial tinha arestas já cacheadas por `Graph.fromEdges`; a entrada sem cache também foi testada. Veja os estados e limites em [`graph-structural-cache-lifecycle-2026-12-22.md`](graph-structural-cache-lifecycle-2026-12-22.md).
