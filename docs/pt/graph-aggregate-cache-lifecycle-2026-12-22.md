# Cache de aggregateMessages e GraphOps — 2026-12-22

Comparei Spark 4.3.0 (`local[2]`, Docker) com os caminhos locais de agregação e coleta do `engine-graph`. O oracle consultou `StorageLevel` na origem e nos `VertexRDD`s retornados.

## Resultado

`Graph.aggregateMessages` chama `vertices.cache()` ao construir a saída; a flag das arestas permanece como estava. Os wrappers `inDegrees`, `outDegrees`, `degrees`, `collectNeighbors`, `collectNeighborIds` e `collectEdges` passam por essa agregação. Em todos os casos observados, o RDD de resultado inicia sem persistência. Quando `EdgeRDD` de entrada já era não cacheado, continua não cacheado.

GraphX valida `EdgeDirection.Both` e lança antes de chamar a agregação nos três métodos de coleta. Assim, a origem mantém suas flags iniciais no caminho de erro. O Rust faz o mesmo antes de atualizar o handle de cache.

## Correção

Os métodos locais retornavam resultados corretos, mas não marcavam a coleção de vértices da origem como cacheada. Agora `aggregate_messages`, `aggregate_messages_with_fields`, os três cálculos de grau e as coletas de vizinhos/arestas atualizam o handle compartilhado de vértices. Nenhuma dessas operações altera a flag de cache das arestas.

`aggregate_messages` e `aggregate_messages_with_fields` agora devolvem `VertexRDD` local, e as variantes `_map` preservam a visão eager. Graus e coletas seguem como mapas. O `VertexRDD` local ainda não herda partições/routing do GraphX; veja [`graph-aggregate-messages-vertex-rdd-2026-12-22.md`](graph-aggregate-messages-vertex-rdd-2026-12-22.md). Nenhum caminho materializa StorageLevel físico ou executa em RDD distribuído.

## Validação

O oracle verificou 12 estados da origem e nove resultados Spark sem cache. O teste focal passou **1/1**; a suíte completa de `engine-graph` passou **114/114 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. Fixture e referência: `crates/engine-graph/tests/fixtures/graph_aggregate_cache_4_3_0.json` e `crates/engine-graph/tests/reference/GraphAggregateCacheReference.scala`. Logs: `target/project_audit/2026-12-22-graph-aggregate-cache/`.

Contrato conferido em [GraphImpl.aggregateMessagesWithActiveSet no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala) e [GraphOps no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala).
