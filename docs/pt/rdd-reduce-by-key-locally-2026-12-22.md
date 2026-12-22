# Verificação de PairRDD.reduceByKeyLocally — 2026-12-22

## Resultado

Spark 4.3.0 e Rust produziram o mesmo mapa para chaves repetidas: `[(1, 1), (2, 7), (3, 6)]`. Um RDD vazio de quatro partições retornou mapa vazio nos dois motores. Valores próprios, como listas, também foram reduzidos; no exemplo a chave 1 resultou em `[1, 3, 4]` e a chave 2 em `[2]`.

`reduceByKeyLocally` é uma action: a lineage não roda antes da chamada. Cada chamada reexecuta as seis entradas quando a origem não está persistida, levando o contador a 6 e depois 12 tanto no Spark quanto no Rust. A saída é um mapa, então não há ordem de iteração garantida; comparações foram normalizadas por chave.

O método Rust já delegava ao combine local de `reduce_by_key` e coleta em mapa. Os casos observados coincidem, sem necessidade de mudança de produção. Isso valida apenas a execução local e o corpus testado; não certifica tentativas de tarefa, distribuição ou efeitos de reducer não associativos.

## Validação

- Oracle: Docker `apache/spark:4.3.0`, `local[2]`, rede desativada, 1 CPU e 2 GiB. Fixture: `crates/engine-rdd/tests/reference/RddReduceByKeyLocallyReference.py`.
- Evidência Spark: `target/project_audit/2026-12-22-rdd-reduce-by-key-locally/spark-reference.log`.
- Teste focal: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd --test native_rdd_reduce_by_key_locally_compat` — 3/3.
- Suíte `engine-rdd`: 122/122 testes em 44 grupos, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-reduce-by-key-locally/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passam.
