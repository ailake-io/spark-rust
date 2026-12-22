# VertexRDD.aggregateUsingIndex — 2026-12-22

`VertexRDD::aggregate_using_index` agrupa mensagens por `VertexId`, descarta IDs que não existem no índice local de vértices e retorna somente os IDs que receberam mensagens. O resultado preserva a contagem de partições declarada no VertexRDD de entrada. A redução usa a função `merge` fornecida pelo chamador.

## Validação com Spark 4.3.0

O oráculo mediu cinco casos: IDs duplicados nas mensagens, destinos ausentes do índice, `Long.MinValue`/`Long.MaxValue`, mensagens vazias, nenhum ID correspondente, índice vazio e uma única mensagem. As saídas e o HashPartitioner de três partições coincidiram. A soma de `Int` também demonstrou o overflow wrapping do Spark (`Int.MaxValue + 1 + 5 = -2147483643`), reproduzido com `i32::wrapping_add` no teste.

Dois testes focados passaram e a suíte completa `engine-graph` passou **88/88**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check`, `git diff --check` e os CSVs também passaram. O teste de laziness confirma que a coleção de vértices usada como índice só é avaliada quando o resultado é lido, reutiliza a cache do pai e é recalculada após `unpersist`. A entrada de mensagens é uma coleção local consumida no momento da chamada; o `VertexRDD` não executa um RDD distribuído nem shuffle.

## Limites

O resultado guarda a contagem local de partições, sem índice GraphX, routing table, agendamento de mensagens ou execução remota. A assinatura Rust recebe pares locais por `IntoIterator`; ela reproduz a semântica de agregação por ID observada, não o plano físico de `aggregateUsingIndex(RDD)`.

Fonte: [VertexRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
