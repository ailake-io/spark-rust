# `Graph.joinVertices` no GraphX — 2026-12-22

`Graph.joinVertices` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com `Graph::join_vertices` em Rust.

## Resultado

Nos três casos medidos, a implementação Rust existente coincidiu com Spark. Atualizações para vértices existentes foram aplicadas; IDs extras na tabela de updates foram ignorados; vértices sem update conservaram seus valores. Tabela vazia e grafo vazio também coincidiram. Todas as arestas conservaram direção, payload, self-loop e duplicatas.

A função de merge só é chamada para vértices que têm atualização correspondente, conforme o contrato de [`GraphOps.joinVertices` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala). Não foi necessário alterar código de produção.

## Limites

O método Rust recebe updates em `BTreeMap`, que não representa chaves duplicadas. GraphX documenta que a tabela deve ter no máximo uma entrada por `VertexId`; testes com duplicatas não definem paridade. O join por RDD, índice VertexRDD, particionamento e shuffle continuam ausentes do runtime local.

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **55/55 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Script Scala e fixture versionada: `crates/engine-graph/tests/reference/JoinVerticesReference.scala` e `crates/engine-graph/tests/fixtures/join_vertices_4_3_0.json`. Saída e logs do Spark: `target/project_audit/2026-12-22-graph-join-vertices/`.

## Complemento — entrega 135

Além dos valores, o cache agora segue o caminho Spark de tipo preservado: `join_vertices` marca as vertices da origem e retorna uma nova vista de edges sem cache. Veja [`graph-join-cache-lifecycle-2026-12-22.md`](graph-join-cache-lifecycle-2026-12-22.md).
