# RDD.filter — 2026-12-22

## Verificação Spark 4.3.0

Comparei `RDD.filter` com `apache/spark:4.3.0`/Scala 2.13.18 em `local[2]`: predicate seletivo, keep-all, keep-none e RDD vazio. Nos quatro casos, Spark preservou a contagem de partições da origem, manteve ordem interna e partições vazias, e `collect` retornou os valores na ordem de partição.

Um acumulador confirmou que o predicado não executa ao construir o RDD e roda uma vez por elemento durante a ação (`0` antes, `8` após `count`). O teste Rust verifica a mesma laziness com um contador atômico e passa por todas as partições.

Focal **1/1**; suíte `engine-rdd` **61/61 testes em 19 grupos**, sem falhas ou ignorados. `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram. Referência e logs em `crates/engine-rdd/tests/reference/RddFilterReference.scala` e `target/project_audit/2026-12-22-rdd-filter/`.

O callback Rust é local ao processo; Spark scheduler, retries e execução distribuída não são cobertos.

## Atualização 2026-12-24

`filter` agora preserva partitioner metadata quando a origem o possui. O teste diferencial consulta chaves existentes e ausentes após `partitionBy(4)` e confirmou a mesma poda por partição do Spark. Veja `docs/pt/rdd-partitioner-metadata-2026-12-24.md`.
