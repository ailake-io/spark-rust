# RDD `rightOuterJoin` — 2026-12-24

## Resultado da comparação

O oráculo Docker Spark 4.3.0 confirmou o produto de valores para chaves duplicadas, a inclusão de chaves que só aparecem no lado direito e a exclusão de chaves que só aparecem à esquerda. Com três partições à esquerda e quatro à direita, o número padrão de partições é 7; para pais vazios com 2 e 4 partições, é 6. `numPartitions=0` produz RDD vazio com zero partições. As saídas por partição para 5 e 2 partições explícitas estão em `target/project_audit/2026-12-24-rdd-native-parity/spark-right-outer-join.log`.

O resultado Spark tem metadata de partitioner, inclusive com zero partições.

## Correção no motor Rust

O padrão agora soma as contagens de partições dos pais e valida o limite de `i32`. A forma explícita zero retorna RDD vazio com zero partições. Resultados com partições positivas carregam `HashPartitioner`; um lookup após transformação que preserva metadata consulta só a partição da chave.

## Validação

- Docker Spark 4.3.0: duplicatas, chaves sem par, pais vazios, layout de partições, default 7/6, zero partições e metadata.
- `native_rdd_right_outer_join_compat`: 4/4 passaram.
- Referência reproduzível: `crates/engine-rdd/tests/reference/RddRightOuterJoinReference.py`.

A execução Rust ainda materializa as entradas localmente; shuffle distribuído, retries e falhas de tarefa permanecem fora desta comparação.
- Suíte completa `cargo test --offline -j 2 -p engine-rdd`: 198/198 passaram; `cargo fmt -p engine-rdd -- --check` passou.
