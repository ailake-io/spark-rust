# RDD.foldByKey — 2026-12-22

## Verificação Spark 4.3.0

O PySpark 4.3.0 em `local[2]` confirmou que `foldByKey` usa o valor neutro uma vez por chave em cada partição de origem que contém essa chave. Com seis pares em três partições e `zeroValue=10`, os resultados foram `(1,28)`, `(2,27)` e `(3,16)`. A contagem padrão de saída foi três; com `numPartitions=5`, foi cinco. Uma lista mutável confirmou cópias independentes do zero por partição. Entrada vazia com quatro partições produziu RDD vazio com quatro partições.

A lineage foi lazy: o acumulador ficou em zero antes da ação e contou seis chamadas ao coletar o resultado. Antes da correção, o teste Rust retornou os mesmos valores, mas acionou 18 chamadas upstream porque cada partição pedida recalculava o shuffle completo. `combine_by_key_partitioned` agora materializa a combinação por chave uma vez, guarda buckets de saída por partição e os reutiliza para as partições solicitadas. Como `foldByKey`, `reduceByKey`, `aggregateByKey`, `groupByKey` e `combineByKey` compartilham essa implementação, a correção serve a essa família.

## Validação

- Fixture PySpark: `crates/engine-rdd/tests/reference/RddFoldByKeyReference.py`; resultados em `target/project_audit/2026-12-22-rdd-fold-by-key/spark-reference.log`.
- Teste focal: **2/2**; inclui valor neutro por partição, partições padrão/explícitas, zero mutável, entrada vazia, laziness e contagem upstream única.
- Suíte `engine-rdd`: **83/83 testes em 30 grupos**, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-fold-by-key/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- `target` permaneceu em **130 GB**, abaixo do teto de 150 GB.

## Limites

O executor Rust é local e mantém o shuffle compartilhado em memória. Esses testes não certificam spill, tolerância a falhas, retries, scheduling distribuído, serialização de closures ou a semântica do cluster. A API Rust expõe `fold_by_key` e `fold_by_key_with_partitions`, em vez da assinatura Python com argumentos opcionais e kwargs.
