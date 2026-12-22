# `Graph.pregel` no GraphX — 2026-12-22

O Pregel do Apache Spark 4.3.0 foi executado em Docker, com Spark `local[2]`, e comparado ao método local `Graph::pregel`.

## Resultado

O grafo de referência tem seis vértices, incluindo um isolado, uma cadeia que entra em ciclo, uma aresta paralela e um self-loop. Os resultados de vértices e arestas coincidiram em **12 combinações**: direções `Out`, `In`, `Either` e `Both`, cada uma com limites de 1, 2 e 5 iterações. Isso conferiu a aplicação de `initialMessage` a todos os vértices, agregação de várias mensagens e preservação das arestas.

Com `sendMsg` sem mensagens, os valores iniciais foram aplicados e nenhuma iteração de mensagens aconteceu, como no Spark. Um grafo vazio permaneceu vazio. Para limite 0 e -1, Spark lança `IllegalArgumentException` com a exigência de que o máximo seja positivo. A API Rust agora usa `i32`, rejeita os dois casos e reproduz o texto; a classe de exceção naturalmente é `GraphError::InvalidPregelIterationCount`.

## Limites

Os valores locais coincidem nos casos medidos, mas Rust percorre uma lista de arestas em memória. O envio e merge de mensagens via RDD, scheduling distribuído, particionamento, serialização Spark e recuperação/checkpoint distribuídos não são reproduzidos. O helper local `pregel_with_checkpoint` continua sendo uma extensão em arquivos JSON Lines, sem equivalência de persistência Spark.

## Validação

O teste focal passou **1/1** e a suíte completa de `engine-graph` passou **69/69 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Referência e fixture: `crates/engine-graph/tests/reference/PregelReference.scala` e `crates/engine-graph/tests/fixtures/pregel_4_3_0.json`. Saída e logs do oracle: `target/project_audit/2026-12-22-graph-pregel/`. Fonte do contrato: [GraphX Pregel, Spark 4.3.0](https://spark.apache.org/docs/4.3.0/graphx-programming-guide.html).
