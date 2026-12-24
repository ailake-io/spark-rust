# Pair RDD: hash portátil de chaves — 2026-12-24

## Diferença reproduzida

O oráculo `apache/spark:4.3.0` com PySpark 3.10.12 foi executado em `local[2]`,
com `PYTHONHASHSEED=0`, quatro partições explícitas, sem rede, 1 CPU e 2 GiB.
Para chaves string, Spark produziu o mesmo layout em `reduceByKey`,
`combineByKey` e `aggregateByKey`:

```text
[[], [('delta', 6)], [], [('alpha', 4), ('beta', 7), ('gamma', 4)]]
```

O Rust anterior usava o hash Java para essas variantes e produzia
`[[('beta', 7), ('delta', 6)], [], [('alpha', 4)], [('gamma', 4)]]`. Era uma
diferença observável do frontend PySpark, embora os valores agregados fossem
iguais.

O oráculo também particionou a entrada com uma função customizada e chamou
`reduceByKey` sem informar uma nova função. O Spark voltou ao `portable_hash`
padrão e manteve quatro partições, pois a entrada já tinha esse particionador.
O Rust agora faz o mesmo e `lookup("beta")` usa a metadata do particionador
resultante.

## Correção e limite

As variantes padrão e com `numPartitions` de `reduceByKey`, `combineByKey`,
`aggregateByKey`, `groupByKey`, `foldByKey` e `groupBy` agora usam hash portátil
PySpark. `HashPartitioner` continua disponível como particionador explícito
compatível com o hash JVM. As variantes `*_with_partitioner` continuam aceitando
implementações Rust customizadas.

O `partitionBy(numPartitions)` padrão também foi auditado e corrigido para usar
`portable_hash`; a forma explícita `partition_by_partitioner(HashPartitioner)`
mantém o hash JVM. O oráculo confirmou layouts para strings, inteiros, valores
`Some`, tuplas e floats, inclusive `+0.0` e `-0.0` juntos. O hash de `NaN` e
`None` não é determinístico em CPython 3.10 por depender da identidade do
objeto. Em três processos com `PYTHONHASHSEED=0`, `hash(None) % 13` variou entre
0, 2 e 7. O RDD Rust retorna `UnsupportedSparkValueKey` para esses valores.

Essas variantes padrão exigem `RddSparkValueKey`; tipos Rust próprios devem
implementar o hash portátil, ou usar a variante com particionador explícito. O
`defaultParallelism` depende do `SparkContext` e não existe no RDD Rust isolado;
as comparações de layout desta verificação usam contagem de partições explícita
ou entrada já particionada. Joins e `subtractByKey` ainda têm trabalho separado
para os casos de chave string; não são marcados como resolvidos por esta
mudança.

## Validação

- Oráculo: `crates/engine-rdd/tests/reference/RddPairKeyHashReference.py`.
- O focal Rust `native_rdd_pair_key_hash_compat` passou **1/1** após a correção.
- Suíte completa `cargo test --offline -j 2 -p engine-rdd`: **228/228 em 71
  alvos**, zero falhas e zero ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check`: passaram.

## Validação de `partitionBy`

- Oráculo: `crates/engine-rdd/tests/reference/RddPartitionByPortableHashReference.py`,
  executado com Docker `apache/spark:4.3.0`, PySpark 3.10.12, `PYTHONHASHSEED=0`,
  `local[2]`, 1 CPU e 2 GiB.
- Layouts capturados para strings, inteiros, valores `Some`, tuplas, floats e
  função de partição customizada. `None` mostrou hash variável entre processos
  e foi reclassificado como não portátil.
- Os focais Rust de `partitionBy`, particionador JVM explícito, floats, hash de
  chaves dos agregados e lookup passaram **21/21**; a suíte completa passou
  **228/228 em 71 alvos**, sem falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check`: passaram.
- Saídas Spark registradas: strings em 4 partições ficam `delta` na 1 e
  `alpha`/`beta`/`gamma` na 3; inteiros `-2`, `1`, `4` em 5 partições ficam
  respectivamente em `3`, `1`, `4`; `Some("Aa")` em 13 partições fica em `9`;
  `None` foi observado na partição `0` nesta execução, mas variou em processos
  Python separados. As tuplas `("Aa",1)`, `("BB",2)`, `("CC",3)` ficam em
  `8`, `11`, `11`; os floats `+0.0`, `-0.0` e `1.5` em 7 partições ficam em
  `0`, `0`, `2`.
