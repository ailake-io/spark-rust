# RDD.max e RDD.min — 2026-12-22

## Verificação Spark 4.3.0 e correção

O oráculo `apache/spark:4.3.0`/PySpark em `local[2]` confirmou máximo/mínimo numérico, `key` sobre registros, desempate pelo primeiro registro e erro em entrada vazia. Para floats, o resultado com NaN acompanha a ordem de redução do Python: `[NaN, 1]` retorna NaN; `[1, NaN]` retorna `1`. O mesmo comportamento apareceu ao ordenar pela chave float.

Antes, Rust limitava `max`/`min` a `Ord`, o que excluía `f32`/`f64`, e não tinha variantes por chave. Agora `max` e `min` aceitam `PartialOrd` e mantêm o primeiro elemento quando há empate ou comparação incomparável. `max_by` e `min_by` aceitam uma função de chave `PartialOrd` e também mantêm o primeiro empate. O comportamento Rust coincide nos casos verificados.

Rust ainda oferece `max_by`/`min_by` em métodos separados, não o argumento opcional `key` diretamente em `max`/`min`; tipos de chave precisam implementar `PartialOrd`. Em entrada vazia Rust retorna `RddError::EmptyReduce`, enquanto PySpark retorna `ValueError` com mensagem própria. A execução de callbacks é local e não cobre retries nem redução distribuída.

## Validação

- Referência PySpark 4.3.0: `crates/engine-rdd/tests/reference/RddMaxReference.py`; logs em `target/project_audit/2026-12-22-rdd-max/`.
- Testes focais: **3/3**.
- Suíte `engine-rdd`: **69/69 testes em 23 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.
