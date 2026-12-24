# RDD `preservesPartitioning` — 2026-12-24

## Resultado da comparação

No Spark 4.3.0, `map`, `flatMap`, `mapPartitions` e `mapPartitionsWithIndex` têm `preservesPartitioning=False` por padrão. Com `False`, o resultado perde a metadata de partitioner e `lookup(2)` avalia 6 itens. Com `True`, Spark mantém o partitioner e o lookup avalia somente os 2 itens da partição-alvo. As saídas e a avaliação lazy coincidem nos dois casos.

Evidência completa: `target/project_audit/2026-12-24-rdd-native-parity/preserves-partitioning-spark.log`.

## Correção no motor Rust

Foram adicionados métodos com flag explícita: `map_with_preserves_partitioning`, `flat_map_with_preserves_partitioning`, `map_partitions_with_preserves_partitioning` e `map_partitions_with_index_and_preserves_partitioning`. Os métodos existentes delegam com `false`, preservando o comportamento padrão. Quando `true`, a transformação copia o partitioner da linhagem; o chamador garante que as chaves continuam na partição correspondente.

## Validação

- Oráculo Docker Spark 4.3.0 confirmou assinaturas, padrão falso, metadata e poda de lookup nos quatro métodos.
- Testes Rust focais: 4/4 passaram; cada método preserva ou remove metadata conforme o flag, e lookup percorre 2 ou 6 valores como Spark.
Referência reproduzível: `crates/engine-rdd/tests/reference/RddPreservesPartitioningReference.py`.
