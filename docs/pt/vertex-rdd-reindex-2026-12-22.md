# VertexRDD.reindex — 2026-12-22

O teste no Spark 4.3.0 encontrou uma falha reproduzível: `VertexRDD.reindex()` lança `IllegalArgumentException: requirement failed`, inclusive para uma entrada vazia. `VertexRDDImpl.reindex` chama `partitionsRDD.map(_.reindex())`; o novo RDD perde o particionador, e o construtor `VertexRDDImpl` exige que ele esteja presente. O spark-rust agora expõe `VertexRDD::reindex() -> Result<_, GraphError>` e reproduz a mensagem observada com `GraphError::VertexRddReindexFailed`.

## Validação

O oracle Docker Spark4.3.0 cobriu cinco chamadas: vértices filtrados, todos os vértices, conjunto visível vazio, entrada vazia e uso do resultado de `reindex` em joins por índice. Todas falharam com a mesma classe/mensagem. Dois testes focados passaram; a suíte completa `engine-graph` passou **96/96**, sem falhas ou ignorados. O teste local confirma também que a falha ocorre antes de avaliar a lineage de entrada.

## Limites

O erro Rust usa `GraphError` em vez da classe JVM `IllegalArgumentException`, mas mantém a mensagem `requirement failed`. Como o Spark não produz um resultado, esta entrega não implementa a compactação de índice pretendida. A identidade do índice e o roteamento continuam ausentes no modelo local.

Fixture: `crates/engine-graph/tests/fixtures/vertex_rdd_reindex_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-vertex-rdd-reindex/`. Fontes: [VertexRDD.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala) e [VertexRDDImpl.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/VertexRDDImpl.scala).
