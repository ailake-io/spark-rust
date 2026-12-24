# Verificação de PairRDD.mapValues — 2026-12-22

## Resultado

PySpark/Spark 4.3.0 e Rust coincidiram na transformação de valores: chaves, duplicatas, ordem e partições de origem são preservadas. Cinco pares produziram cinco chamadas na primeira action e dez após repetir `count`; entrada vazia de quatro partições permaneceu vazia com as quatro partições. Chaves-lista, que não são hashable, também funcionam.

Spark preserva partitioner metadata em `mapValues`. O executor Rust não armazena essa metadata; por isso `lookup` depois de `partitionBy(4).mapValues(...)` devolve os mesmos valores, mas lê todos os cinco registros (Spark lê os dois da partição selecionada). O teste registra esse limite de execução.

O método Rust estava num `impl` que exigia `Eq + Hash`, embora mapear só os valores não precise desses traits. Mudei `map_values` para o impl com bounds `Clone + Send + Sync`, alinhando a superfície para chaves `Vec` e preservando o comportamento existente.

## Validação

- Oráculo: `apache/spark:4.3.0`, `spark-submit --master local[2]`, sem rede, 1 CPU e 2 GiB. Fixture: `crates/engine-rdd/tests/reference/RddMapValuesReference.py`.
- Evidência Spark: `target/project_audit/2026-12-22-rdd-map-values/spark-reference.log`.
- Teste focal: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd --test native_rdd_map_values_compat` — 3/3.
- Suíte: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd` — 116/116 testes em 42 grupos, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-map-values/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.

## Atualização 2026-12-24

`mapValues` agora preserva o partitioner da origem. Após `partitionBy(4)`, `lookup(2)` visita dois valores e `lookup(9)` acrescenta só os dois valores da partição correspondente. O novo teste diferencial cobre também o encadeamento com `flatMapValues` e `filter`; veja `docs/pt/rdd-partitioner-metadata-2026-12-24.md`.
