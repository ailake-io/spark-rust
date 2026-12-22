# Verificação de RDD.repartition — 2026-12-22

## Resultado

Spark 4.3.0 e Rust preservam todos os valores e produzem exatamente a quantidade positiva de partições pedida. Foram comparados pedidos de 1, 2, 5 e 7 partições, entrada vazia com quatro partições, entrada esparsa com cinco partições de saída e rejeição de 0/-1. A entrada vazia também mantém cinco partições de saída; a validação Rust retorna `RddError::InvalidPartitionCount`, enquanto PySpark lança `ValueError`.

`repartition` é lazy. O teste diferencial usou seis valores: nenhuma chamada à origem antes da action, seis na primeira coleta e ainda seis após uma segunda coleta. O Rust anterior recalculava as partições de entrada para cada partição de saída e somava 60 callbacks em duas coletas de cinco partições. Agora a etapa local compartilha uma única materialização bem-sucedida por RDD, e a mesma origem é avaliada seis vezes no total. Se a materialização falha, o erro não fica memorizado: a action seguinte pode tentar de novo; esse caminho também tem teste focal.

Não se compara a colocação exata dos valores em cada partição. PySpark reserializa registros em lotes antes de chamar o shuffle JVM; no oracle observado, oito valores acabaram na mesma partição de saída em um caso. A posição por partição é resultado do shuffle e não um contrato estável. A implementação Scala 4.3.0 começa com `XORShiftRandom` por partição de origem e avança a posição por valor; a implementação Rust mantém esse algoritmo para os valores nativos individuais. A referência é o [RDD.scala do Spark 4.3.0](https://github.com/apache/spark/blob/v4.3.0/core/src/main/scala/org/apache/spark/rdd/RDD.scala) e o [adaptador RDD do PySpark 4.3.0](https://github.com/apache/spark/blob/v4.3.0/python/pyspark/core/rdd.py).

## Validação

- Oracle: Docker `apache/spark:4.3.0`, `local[2]`, sem rede, 1 CPU e 2 GiB. Fixture: `crates/engine-rdd/tests/reference/RddRepartitionReference.py`.
- Evidência Spark: `target/project_audit/2026-12-22-rdd-repartition/spark-reference.log`.
- Testes focais: `native_rdd_repartition_compat` — 3/3; teste interno `repartition_retries_source_after_failed_shuffle_materialization` — 1/1.
- Suíte `engine-rdd`: 126/126 testes em 45 grupos, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-repartition/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passam.

## Conclusão

A divergência confirmada de reexecução da origem foi corrigida. O contrato local de partições, valores, lazy evaluation e validação foi verificado. Distribuição em rede, persistência física do shuffle e recuperação de falha de worker permanecem fora do runtime RDD local.
