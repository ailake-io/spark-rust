# RDD sampling, cache, Cartesian e escrita de texto — Spark 4.3.0

Data: 2026-12-24. Oráculos executados contra Spark 4.3.0 em Docker, com foco nas APIs nativas de `engine-rdd`.

## `takeSample`

O diferencial confirmou as saídas seedadas do PySpark 4.3 para seeds `0`, `42`, `2024` e `-7`, com e sem reposição, além de entrada vazia, quantidade zero, partições esparsas e pedido maior que a entrada. Um pedido sem reposição de 3 bilhões de itens para quatro linhas também retorna as quatro linhas embaralhadas, como PySpark; a implementação anterior rejeitava esse caso por um limite de `i32`.

O motor agora usa MT19937 compatível com `random.Random` do Python 3.10, a fração de sobreamostragem do PySpark, seed por partição, reamostragem e embaralhamento final do driver. A comparação de saída exige a mesma disposição inicial de partições. O PySpark `parallelize(list, 3)` pode dividir a lista em lotes diferentes do `Rdd::parallelize` Rust; o teste constrói quatro partições e aplica `coalesce(3)` nos dois lados para fixar a entrada equivalente.

O Rust mantém um limite local de 10 milhões de elementos para materializar amostras com reposição. O caso de 3 bilhões validado é sem reposição e tem somente quatro valores de entrada.

## `getStorageLevel`, `cache` e `unpersist`

No Spark, `getStorageLevel` retorna `None` inicialmente e depois de `unpersist`; retorna `Memory Serialized 1x Replicated` após `cache()`/`persist()`, antes e depois de uma ação. O teste Rust confirma os estados `None` e `MemoryOnly` e agora também implementa `DiskOnly` por meio de `persist_disk()`; os detalhes dessa API local e o oracle `StorageLevel.DISK_ONLY` estão em [rdd-persist-disk-2026-12-24.md](rdd-persist-disk-2026-12-24.md).

O diferencial encontrou um gap no motor: o cache só alterava o wrapper retornado e não os aliases do mesmo RDD. Agora metadata e partições materializadas são compartilhadas entre aliases. Um teste confirma que coletar pelo alias de origem preenche o cache, coletar pelo retorno de `cache()` não repete a lineage e `unpersist()` por qualquer alias limpa o cache compartilhado.

O motor local tem uma API aditiva para cache local em disco, mas ainda não implementa `MEMORY_AND_DISK`, off-heap, replicação nem block manager distribuído. `RddStorageLevel` não representa todos os flags de `StorageLevel` do Spark. A equivalência do cache em memória continua restrita a esse runtime local.

## `cartesian`

Com quatro valores à esquerda em duas partições e três valores à direita em três partições, Spark produz 12 pares em seis partições. Por ação, acumuladores registram 12 chamadas em cada lado; a segunda ação não cached dobra as contagens. Com a entrada esquerda vazia e duas partições, Spark visita as partições esquerdas seis vezes e não executa o lado direito.

O Rust avaliava cada partição direita uma vez por par de partições. Agora reavalia o iterator direito para cada linha esquerda, conforme `CartesianRDD`, e não toca o lado direito quando a partição esquerda está vazia. Os testes focados confirmam contagens e preservam os testes anteriores de ordem e limites. Retry, speculation e scheduler distribuído continuam fora da cobertura local.

## `saveAsTextFile`

Para três linhas distribuídas em quatro partições, Spark chama a lineage uma vez por partição, incluindo a vazia; repetir a escrita em outro destino executa mais quatro callbacks. Uma entrada vazia com quatro partições também executa quatro callbacks e cria quatro arquivos `part-*` vazios. Se o destino já existe, a chamada falha antes de executar a lineage.

O código Rust já escreve um arquivo por partição, inclusive vazias; a anotação anterior do catálogo que dizia “um arquivo só” estava desatualizada. O diferencial de acumuladores confirma o comportamento local. Codec de compressão, Hadoop FileSystem, retries e semântica distribuída ainda não foram validados.

## Verificação

- Testes focados anteriores: 12 passaram (`cache`, `cartesian`, `getStorageLevel`, `saveAsTextFile`, `takeSample`). O novo `native_rdd_persist_disk_compat` passou 1/1.
- Suíte completa: `cargo test --offline -j 2 -p engine-rdd` terminou sem falhas.
- Formatação: `cargo fmt -p engine-rdd -- --check` passou.
- Fixtures Spark: `crates/engine-rdd/tests/reference/Rdd{TakeSample,StorageLevel,CartesianAccum,SaveTextAccum}Reference.py`.
