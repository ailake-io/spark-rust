# RDD.mapPartitions — 2026-12-22

## Comparação com PySpark 4.3.0

No oráculo `apache/spark:4.3.0` em `local[2]`, `mapPartitions` executou uma vez por partição quando uma ação consumiu o resultado. Com cinco valores em três partições, o callback recebeu os segmentos em ordem e produziu `[1]`, `[5]` e `[9]`. Em quatro partições vazias, o callback foi chamado quatro vezes e o resultado permaneceu vazio. Um acumulador mostrou zero chamadas antes da ação e três depois.

PySpark preserva a contagem de partições. Para PairRDD, o default `preservesPartitioning=False` remove o partitioner e `True` mantém a metadata. O RDD Rust não representa partitioner nem oferece essa opção.

O código Rust coincide nos resultados locais, limites de partição, callback lazy e execução sobre partições vazias; não precisou de alteração de produção. A interface local recebe `Vec<T>` e retorna `Vec<U>`, enquanto PySpark recebe e produz iteradores. O executor materializa cada partição antes e depois do callback, então consumo e produção em streaming não são equivalentes.

## Validação

- Oráculo PySpark 4.3.0: `target/project_audit/2026-12-22-rdd-map-partitions/spark-reference.log`.
- Testes focais: `native_rdd_map_partitions_compat.rs`, **2/2**.
- Suíte `engine-rdd`: **66/66 testes em 22 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário do projeto: 1.948 linhas, ambos com sete campos.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.

Referência e teste: `crates/engine-rdd/tests/reference/RddMapPartitionsReference.py` e `crates/engine-rdd/tests/native_rdd_map_partitions_compat.rs`. O oráculo confirmou comportamento em local mode; retries, serialização dos callbacks Python e scheduling distribuído não foram cobertos.

## Atualização 2026-12-24: preservação do partitioner

`map_partitions_with_preserves_partitioning(function, bool)` e `map_partitions_with_index_and_preserves_partitioning(function, bool)` agora carregam a opção Spark. O padrão dos métodos existentes é `false`; `true` copia a metadata. Os quatro testes e o oráculo estão em `docs/pt/rdd-preserves-partitioning-2026-12-24.md`.
