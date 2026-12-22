# VertexRDD.filter — 2026-12-22

A implementação local `VertexRDD::filter` já preservava a contagem declarada de partições e adiava o predicado até a materialização. A validação diferencial não encontrou divergências; nenhuma mudança de produção foi necessária.

## Validação com Spark 4.3.0

O oráculo executado no container oficial `apache/spark:4.3.0` comparou quatro casos: IDs pares com `Long.MinValue`/`Long.MaxValue`, manter todas as entradas, remover todas e RDD vazio com quatro partições. Conteúdo e número de partições coincidiram. O teste Rust também verifica que o predicado não é chamado antes de `collect`, que roda uma vez para cada vértice de entrada, e que o resultado conserva metadata para `partition_of`.

Teste focal 1/1; suíte `engine-graph` 104/104, sem falhas ou ignorados.

## Limites

O teste mede semântica local e contagem de partições. Não modela a execução preguiçosa por tarefas/distribuída do Spark, divisão física de vértices, identidade do índice GraphX ou custo de shuffle.

Fixture: `crates/engine-graph/tests/fixtures/vertex_rdd_filter_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-vertex-rdd-filter/`. Fonte: [VertexRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
