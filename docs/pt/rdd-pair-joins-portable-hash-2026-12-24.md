# RDD pair joins e hash portátil — 2026-12-24

## Resultado

O oracle `RddPairJoinSubtractHashReference.py`, executado em `apache/spark:4.3.0`
com PySpark 3.10.12, `PYTHONHASHSEED=0` e `local[2]`, confirmou que `cogroup`,
`join`, joins externos e `groupWith` particionam chaves como PySpark com
`portable_hash`. Para entradas com 3 e 2 partições, os defaults observados têm
5 partições; `groupWith` de pais com 3, 2 e 3 partições tem 8.

O Rust agora usa o hash portátil e registra partitioner metadata em `cogroup`,
`groupWith`, `join`, `leftOuterJoin`, `rightOuterJoin` e `fullOuterJoin`. Os
métodos default usam a soma das partições dos pais, e as variantes explícitas
respeitam a contagem pedida. `join` preserva a metadata criada pelo outer join.
`HashPartitioner` explícito continua mantendo a semântica JVM em APIs que o
recebem.

## Validação

- Docker Spark 4.3.0/PySpark 3.10.12: layouts default e explícitos de `cogroup`,
  `join`, joins externos e `groupWith` comparados por partição.
- Focais `native_rdd_full_outer_join_compat`,
  `native_rdd_pair_join_hash_compat` e `native_rdd_right_outer_join_compat`:
  **11/11**.
- `cargo test --offline -j 2 -p engine-rdd`: **232/232 em 72 alvos**, sem falhas.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check`: passaram.

## Limites e próximo gap

Chaves `None` e NaN não têm hash portátil reproduzível entre processos CPython
3.10: o Rust retorna erro explícito em vez de afirmar um bucket estável. A
execução continua local, sem scheduler, retry, spill ou shuffle distribuído.

O oracle também mostrou que `subtractByKey` ainda diverge no layout para strings
e para a chave inteira `-1`, pois esse caminho ainda usa `HashPartitioner` JVM.
A correção de `subtractByKey` é a próxima frente, separada deste commit.
