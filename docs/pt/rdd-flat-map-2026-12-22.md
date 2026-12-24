# RDD.flatMap — 2026-12-22

## Verificação Spark 4.3.0

Comparei `RDD.flatMap` com `apache/spark:4.3.0`/Scala 2.13.18 em `local[2]`. Uma origem com três partições aplicou resultados vazios, únicos e múltiplos por elemento, mantendo duplicatas e ordem. As partições resultantes foram `[[10,11], [30], [-4,4,-4,50,51]]`; Spark e Rust coletaram `[10,11,30,-4,4,-4,50,51]` e mantiveram as três partições.

O caso que remove todas as linhas e uma origem vazia também mantiveram três partições vazias. Um acumulador confirmou laziness: zero chamadas antes da ação e cinco após `count`. A implementação Rust já coincidia; não houve mudança de produção.

Focal **1/1**; suíte `engine-rdd` **62/62 testes em 20 grupos**, sem falhas ou ignorados. `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram. Referência e logs em `crates/engine-rdd/tests/reference/RddFlatMapReference.scala` e `target/project_audit/2026-12-22-rdd-flat-map/`.

Callbacks Python, retries e scheduling distribuído não são reproduzidos pelo executor local Rust.

## Atualização 2026-12-24: preservação do partitioner

`flat_map_with_preserves_partitioning(function, bool)` agora corresponde à opção PySpark. O default do método existente é `false`; ao passar `true`, o RDD derivado mantém a metadata do partitioner. Os testes Spark 4.3.0/Rust e a limitação de execução local estão em `docs/pt/rdd-preserves-partitioning-2026-12-24.md`.
