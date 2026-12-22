# `GraphOps.collectEdges` no GraphX — 2026-12-22

`GraphOps.collectEdges` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com o novo `Graph::collect_edges` em Rust.

## Resultado

As direções In, Out e Either coincidiram por vértice, preservando orientação e payload das arestas originais, paralelas e IDs extremos. Vértices isolados são omitidos. Em Either, cada aresta chega aos dois extremos; um self-loop aparece duas vezes para seu único vértice. `EdgeDirection.Both` retorna a mensagem Spark exata; Rust usa `GraphError::UnsupportedEdgeDirection`, portanto a classe de erro difere de `SparkException`.

O contrato está em [`GraphOps.collectEdges` do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala). A coleta local não reproduz placement, RDD de mensagens nem agregação distribuída.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **60/60 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/CollectEdgesReference.scala` e `crates/engine-graph/tests/fixtures/collect_edges_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-collect-edges/`.
## Complemento: lifecycle de cache

`collectEdges` cacheia os vértices da origem pelo caminho `aggregateMessages`; arestas preservam seu estado e o resultado inicia sem cache. `EdgeDirection.Both` falha sem alterar as flags. Veja [`graph-aggregate-cache-lifecycle-2026-12-22.md`](graph-aggregate-cache-lifecycle-2026-12-22.md).
