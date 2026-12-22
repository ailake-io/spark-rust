# `GraphOps.pickRandomVertex` no GraphX — 2026-12-22

`GraphOps.pickRandomVertex` do Apache Spark 4.3.0 foi executado em Docker com `local[2]` e comparado ao método local `Graph::pick_random_vertex`.

## Resultado

No Spark, 128 amostras de um grafo com cinco vértices retornaram os IDs `0..4` com contagens `21, 31, 33, 16, 27`. O grafo com um único vértice retornou sempre o ID `42` em oito amostras; as 32 amostras do grafo com 64 vértices também pertenciam ao conjunto de IDs válido. O resultado do Spark é aleatório e essas contagens são evidência de uma execução, não uma sequência reproduzível.

O Rust agora fornece `pick_random_vertex() -> Result<VertexId, GraphError>`. A seleção local usa um estado aleatório do processo e rejeição de faixa para evitar viés do resto da divisão; os testes verificam associação ao grafo, vértice único e distribuição ampla em 5.000 amostras. Não há igualdade de sequência entre Spark e Rust, e as estruturas locais não reproduzem a amostragem nem as ações distribuídas de RDD.

Há uma diferença deliberada no grafo vazio: a implementação Spark calcula uma probabilidade infinita, amostra repetidamente o RDD vazio e nunca sai do laço. Esse caso não foi executado no Spark para evitar bloquear o processo. Rust retorna `GraphError::EmptyGraph` imediatamente.

## Validação

O teste focal passou **1/1** e a suíte completa de `engine-graph` passou **68/68 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Referência, fixture e teste: `crates/engine-graph/tests/reference/RandomVertexReference.scala`, `crates/engine-graph/tests/fixtures/random_vertex_4_3_0.json` e `crates/engine-graph/tests/pick_random_vertex.rs`. A saída do oráculo e o log ficam em `target/project_audit/2026-12-22-graph-random-vertex/`. O método Spark está em [`GraphOps.pickRandomVertex` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala).
