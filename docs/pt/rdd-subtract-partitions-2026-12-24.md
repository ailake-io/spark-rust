# RDD `subtract` e `subtractByKey` — 2026-12-24

Os oráculos Docker com Apache Spark 4.3.0 confirmaram que os métodos PySpark usam `P_left + P_right` como contagem padrão de partições. A API Python também aceita `numPartitions` explícito. O layout é produzido pelo particionador hash, e entradas vazias mantêm a contagem padrão ou explícita escolhida.

O motor RDD Rust antes usava `max(P_left, P_right)` em `subtract` e só `P_left` em `subtract_by_key`; também não expunha a contagem explícita. Corrigi os dois métodos para usar a soma por padrão e adicionei `subtract_with_partitions` e `subtract_by_key_with_partitions`. Os resultados são distribuídos por `HashPartitioner`, e `subtractByKey` registra essa metadata para que `lookup` possa consultar só a partição correspondente.

Os testes verificam layout por partição, duplicatas, entradas vazias, contagens explícitas 2 e 5, contagem inválida, ações repetidas e `lookup` para chaves presentes e ausentes. Validação: `cargo test --offline -j 2 -p engine-rdd --test native_rdd_basic_combinators_compat --test native_rdd_subtract_by_key_compat --test native_rdd_subtract_by_key_partitions_compat` passou 13/13.

O runtime permanece local: este ajuste não implementa shuffle distribuído, particionador customizado nem recuperação após falha. O oráculo usa chaves `i32`; outros tipos e sua equivalência de hash com Python ainda precisam de validação. Referências reproduzíveis: `crates/engine-rdd/tests/reference/RddBasicCombinatorsReference.py` e `crates/engine-rdd/tests/reference/RddSubtractByKeyReference.py`; logs Docker em `target/project_audit/2026-12-24-rdd-native-parity/basic-combinators-spark.log` e `subtract-by-key-spark.log`.
