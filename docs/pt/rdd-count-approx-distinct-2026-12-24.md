# RDD `countApproxDistinct` — 2026-12-24

## Resultado da comparação

A referência `apache/spark:4.3.0` (PySpark 3.10.12, `local[2]`) confirmou as estimativas:

| Entrada | `relativeSD=0.05` | `relativeSD=0.1` | `relativeSD=0.01` |
| --- | ---: | ---: | ---: |
| Inteiros de 0 a 999 | 1006 | 1194 | 1001 |
| Strings `key-0000` a `key-0999` | 993 | 870 | 1003 |
| Tuplas `(i % 17, group-(i % 11), i)` | 963 | 977 | 1004 |

Quatro valores distintos retornam 4 nas precisões 0.05 e 0.1. RDD vazio retorna 0 nas duas precisões testadas. A saída completa está em `target/project_audit/2026-12-24-rdd-native-parity/count-approx-distinct-spark.log`.

## Correção no motor Rust

O estimador anterior usava `DefaultHasher` e HLL clássico, divergindo do hash portable do PySpark e do `HyperLogLogPlus` do stream-lib. O novo módulo `spark_hll.rs` porta o hash de inteiros e strings do CPython 3.10 com seed zero, a combinação portable de tuplas, MurmurHash64A, registradores, tabelas de bias, linear counting e limiares do stream-lib 2.9.8. `count_approx_distinct` usa precisão padrão de 5%.

A superfície compatível cobre inteiros primitivos Rust, boolean, `String`, floats finitos/infinito, algumas formas `Option` e tuplas listadas no módulo. NaN e tipos Rust sem codificação portable retornam erro explícito: CPython 3.10 calcula o hash de NaN a partir do endereço do objeto, e `std::hash::Hash` não reproduz o contrato Spark.

## Validação

- Oráculo Docker Spark 4.3.0: 13 casos concluídos com os valores acima.
- Testes isolados do módulo HLL via `rustc --test`: 5 passaram.
- Integração Cargo `native_rdd_count_approx_distinct_compat`: 3/3 passaram.
- `cargo test --offline -j 2 -p engine-rdd`: suíte completa do crate passou; `cargo fmt -p engine-rdd -- --check` também passou.
