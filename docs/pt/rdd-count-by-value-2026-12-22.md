# RDD.countByValue — 2026-12-22

## Verificação Spark 4.3.0

O oráculo `apache/spark:4.3.0`/PySpark em `local[2]` contou sete valores em quatro partições e retornou `{1: 3, 2: 2, 3: 1, 4: 1}`. Valores repetidos em partições diferentes foram combinados. Entrada vazia retornou `{}`. O acumulador ficou em zero antes da ação e chegou a sete após `countByValue`.

O Rust já coincidia nos casos testados; não houve mudança de produção. `count_by_value` requer `T: Eq + Hash` e retorna `HashMap<T, u64>`. Floats Rust não implementam essas traits diretamente; contagens acima de `u64::MAX`, tipos Python não hasháveis e retries/scheduling distribuídos não são reproduzidos.

## Validação

- Referência PySpark 4.3.0: `crates/engine-rdd/tests/reference/RddCountByValueReference.py`; log em `target/project_audit/2026-12-22-rdd-count-by-value/spark-reference.log`.
- Testes focais: **2/2**.
- Suíte `engine-rdd`: **77/77 testes em 27 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.
