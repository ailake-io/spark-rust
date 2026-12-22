# RDD.fullOuterJoin — 2026-12-22

## Verificação Spark 4.3.0

O PySpark 4.3.0 em `local[2]` juntou quatro pares do lado esquerdo em três partições com cinco pares do lado direito em quatro partições. Repetições de chave produziram o produto dos valores correspondentes; as chaves `2` e `3` sem correspondência preservaram, respectivamente, apenas o lado esquerdo e o direito. Com `numPartitions=5`, Spark colocou os resultados nas partições `[]`, chave `1`, chave `2`, chave `3` e chave `4`, nessa ordem.

O padrão de partições também foi verificado. Spark criou sete partições para fontes com três e quatro partições, e duas para fontes com uma e uma. Rust usava o máximo das contagens. `full_outer_join` agora usa a soma; `full_outer_join_with_partitions` preserva a contagem explícita. PySpark aceita `numPartitions=0` e retorna RDD com zero partições/zero linhas, mesmo com entradas não vazias; Rust agora reproduz esse resultado.

Os callbacks da origem foram lazy: antes da ação, zero em ambos os lados; depois, quatro valores esquerdos e cinco direitos. Uma segunda ação manteve os acumuladores em quatro/cinco, mostrando reuso do shuffle no Spark. Rust agora materializa todas as partições do join em uma vez e reutiliza os buckets; antes, recalculava ambos os lados para cada partição de saída.

## Validação

- Fixture PySpark: `crates/engine-rdd/tests/reference/RddFullOuterJoinReference.py`; resultados em `target/project_audit/2026-12-22-rdd-full-outer-join/spark-reference.log`.
- Testes focais: **3/3**, incluindo duplicatas, chaves sem par, layout de partições, default/explicito/zero, reuso e callbacks upstream.
- Suíte `engine-rdd`: **92/92 testes em 33 grupos**, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-full-outer-join/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- `target` permaneceu em **130 GB**, abaixo do teto de 150 GB.

## Limites

O shuffle local é materializado em memória. O teste Spark é `local[2]`, sem falhas artificiais; não certifica spill, retries ou scheduling distribuído. A API Rust usa métodos próprios para contagem explícita, além da adaptação do default local à soma observada.
