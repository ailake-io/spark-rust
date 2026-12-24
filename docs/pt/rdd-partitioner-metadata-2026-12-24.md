# Metadata de partitioner no RDD nativo — Spark 4.3.0

Data: 2026-12-24. Referência: `apache/spark:4.3.0`, PySpark `local[2]`.

## Resultado diferencial

Depois de `partitionBy(4)`, Spark mantém o partitioner em `mapValues`, `flatMapValues` e `filter`. Para a chave `2`, cada operação visita os dois registros na partição correspondente; a busca da chave ausente `9` visita somente a partição 1 e acumula os callbacks dos registros existentes ali. Na cadeia `mapValues` → `flatMapValues` → `filter`, os contadores passam de `2/2/4` para `4/4/8` entre a chave encontrada e a ausente.

`groupByKey(4)` e `repartitionAndSortWithinPartitions(4)` também deixam o partitioner disponível para `lookup`: a consulta `2` visita apenas sua partição. Um particionador customizado foi comparado com uma função Python `abs(key) % 3`: a chave encontrada visita um registro e a ausente visita a mesma partição, totalizando dois callbacks. O RDD cacheado conserva o metadado. Um RDD de zero partições retorna vazio sem tentar consultar um partitioner inexistente. Os valores, a ordem local e os números de callbacks Rust coincidem com os casos correspondentes do Spark.

## Alteração no motor

`RddMetadata` agora guarda um handle de partitioner tipado e apagado do tipo, e o replica ao criar aliases de cache e checkpoint. `partitionBy`, todas as variantes que usam o shuffle compartilhado de `combineByKey` e `repartitionAndSortWithinPartitions` registram o partitioner de saída. `mapValues`, `flatMapValues` e `filter` mantêm o metadado da origem. `lookup` calcula a partição da chave e avalia apenas essa partição; sem metadata, mantém a busca sequencial.

Os testes antigos de `lookup` e `mapValues` que esperavam varredura de todas as partições foram atualizados para refletir o resultado Spark. Os testes novos também cobrem encadeamento, `groupByKey`, `repartitionAndSortWithinPartitions`, cache e RDDs de zero partições.

## Limites

O executor e os callbacks continuam locais. Particionadores Rust customizados não são serialização de `partitionFunc` Python, e o fallback de hash para tipos genéricos não promete reproduzir `portable_hash` para qualquer chave Python. A implementação não fornece scheduler distribuído, retries ou `preservesPartitioning` em overloads de `map`/`mapPartitions` que ainda não expõem essa opção.

## Verificação

- Oráculo Docker: `crates/engine-rdd/tests/reference/RddPartitionerMetadataReference.py`.
- Log diferencial: `target/project_audit/2026-12-24-rdd-partitioner/spark-reference.log`.
- Teste específico: `native_rdd_partitioner_metadata_compat`, 8/8.
- Suíte `cargo test --offline -j 2 -p engine-rdd`: 169/169 em 57 grupos, sem falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
