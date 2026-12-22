# Verificação de RDD.intersection — 2026-12-22

## Resultado

O diferencial PySpark/Spark 4.3.0 confirmou que `intersection` remove duplicatas mesmo quando aparecem em ambos os lados e preserva os valores comuns. Com pai esquerdo de 3 partições e pai direito de 4, a saída tem 7 partições. Para `[1, 2, 2, 3, 4, 4]` e `[2, 2, 4, 5]`, o Spark devolveu `[2, 4]`, alocados em p2 e p4 pelo hash padrão. Entradas vazias mantêm a soma das partições: 2+4=6, 3+2=5 e 3+4=7.

A action é lazy. Na primeira coleta, os callbacks upstream executam seis vezes à esquerda e quatro à direita; a repetição de `count` não os executa novamente. A implementação anterior Rust usava `max(partitions)` e recalculava as duas fontes para cada partição de saída. Corrigi a partição padrão para a soma e materializei os buckets de saída uma vez por lineage, com o resultado/erro compartilhado entre actions.

## Validação

- Oráculo: `apache/spark:4.3.0`, `spark-submit --master local[2]`, sem rede, 1 CPU e 2 GiB. Fixture: `crates/engine-rdd/tests/reference/RddIntersectionReference.py`.
- Evidência Spark: `target/project_audit/2026-12-22-rdd-intersection/spark-reference.log`.
- Teste focal: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd --test native_rdd_intersection_compat` — 3/3.
- Suíte: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd` — 106/106 testes em 38 grupos, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-intersection/cargo-test.log`.
- `cargo fmt -p engine-rdd` aplicado; `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.

A API local usa `Eq + Hash`, mantém a primeira ordem observada localmente e guarda o resultado em memória. Isso reproduz os casos medidos; não modela shuffle remoto, retries, concorrência de tarefas ou ciclo de vida dos shuffle files do Spark.
