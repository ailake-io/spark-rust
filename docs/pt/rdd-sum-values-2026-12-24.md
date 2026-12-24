# Verificação de RDD.sum e PairRDD.values — 2026-12-24

## Resultado

`PairRDD.values()` agora projeta valores sem exigir `Eq + Hash` da chave. O Spark 4.3.0 confirmou ordem, duplicatas, partições de origem, avaliação lazy, repetição da lineage, entrada vazia com partições preservadas e chaves Python do tipo lista. O teste Rust reproduz esses casos, incluindo chave `Vec`.

`RDD.sum()` agora é genérico para inteiros primitivos com checagem de overflow, `BigInt`, `f32` e `f64`. `BigInt` preserva a soma inteira sem limite fixo, como o `int` do Python. A diferença de float depende da versão do Python que executa PySpark: a imagem `apache/spark:4.3.0` usada no diferencial contém Python 3.10.12 e soma `[1e16, 1.0, -1e16]` em `0.0` com 1, 2 ou 3 partições; Python 3.14.7 usa soma compensada e retorna `1.0` com uma partição. O Rust corresponde ao oráculo Docker Python 3.10.12. Esse caso não é invariável entre runtimes Python.

## Validação

- Oráculo Spark: `apache/spark:4.3.0`, `local[2]`, 1 CPU, 2 GiB, sem rede. Fixtures: `crates/engine-rdd/tests/reference/RddSumReference.py` e `RddValuesReference.py`.
- `cargo test --offline -p engine-rdd --test native_rdd_sum_compat`: 5 testes passaram.
- `cargo test --offline -p engine-rdd --test native_rdd_values_compat`: 2 testes passaram.
- `cargo test --offline -p engine-rdd`: suíte completa passou, sem falhas ou testes ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- `target` permaneceu em 142 GB, abaixo do limite de 150 GB.

## Limites restantes

Tipos inteiros Rust de largura fixa retornam `NumericOverflow` quando excedem o tipo; `BigInt` cobre o domínio inteiro sem limite. A soma de floats pode variar com a versão Python do oráculo. O executor RDD continua local e estes testes não certificam retries ou execução distribuída.
