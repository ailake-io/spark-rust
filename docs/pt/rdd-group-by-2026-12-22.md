# RDD.groupBy — 2026-12-22

## Verificação Spark 4.3.0

O PySpark 4.3.0 em `local[2]` agrupou `[1,2,3,4,5,6,7]` por `value % 3`, retornando `0:[3,6]`, `1:[1,4,7]` e `2:[2,5]`. A contagem padrão ficou em quatro partições, igual à origem; `numPartitions=5` produziu cinco. A função de grupo e a lineage foram lazy. Um acumulador contou sete avaliações após a primeira ação e permaneceu em sete após uma segunda ação que reusou o shuffle.

Com `numPartitions=2` e `partitionFunc(key)=0` para chaves pares e `1` para ímpares, o Spark colocou as chaves `0` e `2` na partição 0 e a chave `1` na partição 1. Rust agora tem `group_by_with_partitions` e `group_by_with_partitioner` para esses casos. Os valores e o layout normalizado coincidiram.

PySpark `groupBy(..., 0)` e `groupByKey(0)` retornaram RDDs com zero partições e sem linhas. Rust agora reproduz esse resultado. `group_by_key_with_partitions` também foi redirecionado ao núcleo compartilhado de combine: a origem é agrupada uma vez e os buckets são reutilizados, corrigindo a repetição de upstream causada por calcular todos os grupos para cada partição pedida.

## Validação

- Fixture PySpark: `crates/engine-rdd/tests/reference/RddGroupByReference.py`; resultados em `target/project_audit/2026-12-22-rdd-group-by/spark-reference.log`.
- Testes focais: **4/4**, cobrindo resultado/ordem normalizada, partições padrão/explícitas/customizadas, zero, vazio, laziness e reuso de shuffle em `groupBy`/`groupByKey`.
- Suíte `engine-rdd`: **98/98 testes em 35 grupos**, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-group-by/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- `target` permaneceu em **130 GB**, abaixo do teto de 150 GB.

## Limites

O shuffle local fica em memória. `RddPartitioner<K>` representa a partição customizada em Rust, não executa uma closure Python distribuída. A ordem de valores dentro dos grupos não é contrato; as comparações ordenam os valores antes de validar.
