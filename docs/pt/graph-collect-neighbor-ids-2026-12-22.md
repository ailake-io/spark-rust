# `GraphOps.collectNeighborIds` no GraphX — 2026-12-22

`GraphOps.collectNeighborIds` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com o novo `Graph::collect_neighbor_ids` em Rust.

## Resultado

As direções In, Out e Either coincidiram por vértice. A coleta preserva multiplicidade: paralelas repetem IDs e um self-loop aparece uma vez em In/Out e duas vezes em Either. Vértices isolados retornam lista vazia. A ordem foi comparada como multiconjunto porque agregação distribuída não oferece ordem universal.

Spark rejeita `EdgeDirection.Both` com `SparkException` e a mensagem específica de `collectNeighborIds`. Rust retorna `GraphError::UnsupportedNeighborIdDirection` com a mesma mensagem textual; a classe concreta do erro continua diferente entre Scala/JVM e Rust.

O contrato está em [`GraphOps.collectNeighborIds` do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala). A coleta local não reproduz o RDD de mensagens, placement nem agregação distribuída.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **59/59 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/CollectNeighborIdsReference.scala` e `crates/engine-graph/tests/fixtures/collect_neighbor_ids_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-collect-neighbor-ids/`.
## Complemento: lifecycle de cache

`collectNeighborIds` cacheia os vértices da origem no Spark 4.3.0; o resultado inicia sem cache. `EdgeDirection.Both` falha antes da agregação sem mudar a origem. Veja [`graph-aggregate-cache-lifecycle-2026-12-22.md`](graph-aggregate-cache-lifecycle-2026-12-22.md).
