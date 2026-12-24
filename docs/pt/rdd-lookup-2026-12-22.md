# Verificação de PairRDD.lookup — 2026-12-22

## Resultado

PySpark/Spark 4.3.0 e Rust devolveram todos os valores da chave encontrada, na ordem observada, e lista vazia para chave ausente ou RDD vazio. No RDD sem partitioner, a primeira lookup executou os cinco callbacks e a busca ausente repetiu a varredura, totalizando dez.

No RDD com `partitionBy(4, key % 4)` seguido de `mapValues`, Spark preservou o partitioner e `lookup(2)` leu apenas a partição da chave: devolveu `['b', 'e']` com dois callbacks. `lookup(9)` visitou apenas a partição 1 e acrescentou dois callbacks, chegando a quatro. Rust devolveu os mesmos valores, mas executou todos os cinco callbacks em cada chamada (5 e 10), pois o RDD local não guarda partitioner metadata. Os testes preservam esse limite como diferença de execução.

## Validação

- Oráculo: `apache/spark:4.3.0`, `spark-submit --master local[2]`, sem rede, 1 CPU e 2 GiB. Fixture: `crates/engine-rdd/tests/reference/RddLookupReference.py`.
- Evidência Spark: `target/project_audit/2026-12-22-rdd-lookup/spark-reference.log`.
- Teste focal: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd --test native_rdd_lookup_compat` — 3/3.
- Suíte: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd` — 113/113 testes em 41 grupos, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-lookup/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.

Não houve mudança de produção. Para reproduzir o caminho seletivo de Spark em RDDs particionados, o motor Rust precisaria modelar e propagar partitioner metadata. Execução, erros de tarefa e retries continuam locais.

## Atualização 2026-12-24

O gap de partitioner metadata foi fechado para o motor RDD local. `partitionBy`, `combineByKey` e `repartitionAndSortWithinPartitions` agora registram o particionador; `mapValues`, `flatMapValues`, `filter` e cache o preservam. `lookup` após `partitionBy(4).mapValues(...)` visita dois callbacks para a chave `2` e chega a quatro após a chave ausente `9`, igual ao Spark. Veja `docs/pt/rdd-partitioner-metadata-2026-12-24.md` e `native_rdd_partitioner_metadata_compat.rs`.
