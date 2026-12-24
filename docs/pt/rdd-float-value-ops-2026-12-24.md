# RDD float keys: countByValue, distinct e intersection — 2026-12-24

## Oráculo Spark 4.3.0

O fixture `crates/engine-rdd/tests/reference/RddFloatValueOperationsReference.py`
foi executado na imagem `apache/spark:4.3.0`, PySpark 3.10.12, `local[2]`, sem
rede, 1 CPU e 2 GiB. Spark confirmou:

```text
COUNT_BY_VALUE|[(-0.0, 2), (1.25, 2), (2.5, 1)]
DISTINCT|[-0.0, 1.25, 2.5]
DISTINCT_PARTITIONS|[[1.25, -0.0, 2.5], [], []]
INTERSECTION|[-0.0, 2.5]
INTERSECTION_PARTITIONS|[[-0.0], [], [2.5], []]
TUPLE_COUNTS|[((1.25, -0.0), 2), ((2.5, 1.0), 1)]
TUPLE_DISTINCT|[(1.25, -0.0), (2.5, 1.0)]
```

`-0.0` e `0.0` contam como a mesma chave e a primeira representação, `-0.0`,
permanece. A distribuição das partições corresponde ao hash portátil Python
usado pelo PySpark 3.10. A referência também confirma igualdade/hash de tuplas
com floats.

## Implementação Rust

`count_by_value`, `distinct` e `intersection` agora usam `RddSparkValueKey` e
hash portátil compatível com PySpark para tipos suportados. Isso remove o
bloqueio de `Eq + Hash` para `f32`/`f64` e mantém a semântica de igualdade de
float, inclusive signed zero. O retorno de `count_by_value` é
`RddValueCounts<T>` para admitir `f64`; `get`, `contains_key`, `iter` e
`into_hash_map` cobrem os usos comuns. Tipos Rust próprios precisam implementar
`RddSparkValueKey` com o hash portátil correspondente.

NaN retorna `UnsupportedSparkValueKey`: o hash de NaN no CPython 3.10 depende da
identidade do objeto Python e não pode ser reproduzido como hash estável do
valor Rust. O teste focal confirma o erro em `count_by_value` e na avaliação de
`distinct`. O resultado continua sendo um shuffle local em memória; retries,
scheduler e persistência de shuffle distribuído permanecem fora deste escopo.

## Validação

- Oráculo Spark Docker: saídas acima, incluindo layout das partições e tuplas.
- `cargo test --offline -j 2 -p engine-rdd --test native_rdd_float_value_ops_compat`: **1/1**, incluído na suíte final.
- `cargo test --offline -j 2 -p engine-rdd`: **224/224 em 70 alvos**, zero falhas e zero ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check`: passaram.
