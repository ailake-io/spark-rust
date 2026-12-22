# VertexRDD a partir de pares — 2026-12-22

`VertexRDD::from_pairs(vertices, num_partitions)` agora constrói um índice local a partir de um iterador de pares, deduplica IDs e registra a contagem local do `HashPartitioner`. A política Rust mantém a primeira ocorrência de cada ID. Spark declara o vencedor como arbitrário; no oracle 4.3.0, todos os casos duplicados também mantiveram a primeira ocorrência.

## Validação com Spark 4.3.0

O Docker comparou seis cenários: duplicatas com `Long.MinValue`/`Long.MaxValue`, entradas vazias com uma e três partições, IDs únicos com uma partição, duplicatas em ordem reversa e zero partições. Para as entradas válidas, valores, IDs únicos e contagem de partições coincidiram. Zero partições falhou no Spark com `IllegalArgumentException: Positive number of partitions required`; Rust retorna `GraphError::InvalidVertexRddPartitionCount` com a mesma mensagem.

Os dois testes focados passaram e a suíte completa `engine-graph` passou **99/99**, sem falhas ou ignorados. O iterador local é consumido durante a construção, ao contrário de um RDD Spark lazy.

## Limites

O construtor recebe uma coleção local e número explícito de partições. Não executa `RDD.partitionBy`, não faz shuffle, não guarda índice compacto GraphX e não modela uma função de partição fornecida pelo usuário. A escolha local da primeira duplicata é determinística; o Spark não promete essa escolha.

Fixture: `crates/engine-graph/tests/fixtures/vertex_rdd_from_pairs_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-vertex-rdd-from-pairs/`. Fonte: [VertexRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
