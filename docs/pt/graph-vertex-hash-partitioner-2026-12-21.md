# HashPartitioner de vértices no motor Rust — 2026-12-21

`VertexRDD::partition_id` usava `(Long.hashCode(id) & Int.MaxValue) % n`. O Spark4.3.0 usa o resto não negativo de Long.hashCode. As fórmulas divergem quando o hash é negativo e a contagem não divide2^31: para o ID2147483648 em três partições, o Rust retornava0 e o Spark retorna1.

O motor Rust agora usa o resto euclidiano do hash Long de32bits. `partition_of`, `partitioned_by_hash` e `repartition` aplicam a mesma regra. O posicionamento local de vértices isolados em `Graph::partition_by` também passou a usar HashPartitioner, incluindo Long.MIN_VALUE, em vez de submetê-los à fórmula de particionamento de arestas.

As APIs Rust de atribuição/reparticionamento exigem contagem positiva que caiba em Int do Spark. Zero não é mais convertido silenciosamente em uma partição. Isso não reproduz todos os detalhes de construção/erros da classe JVM HashPartitioner, cujo construtor aceita zero e cuja consulta não nula falha por divisão por zero.

## Verificação

O gerador `tests/reference/VertexPartitionReference.java` chama o HashPartitioner real do Spark4.3.0 com Long boxed. O fixture possui1.450 atribuições, com IDs negativos e extremos de32/64bits,128 IDs pseudoaleatórios e dez contagens de partições, incluindo Int.MaxValue para o cálculo isolado do índice.

As1.450 comparações coincidiram. Os testes também verificam os buckets reais de VertexRDD, a preservação de atributos/particionador após map_values e a colocação de isolados sob as quatro estratégias de arestas. Contagens inválidas são rejeitadas sem alocação artificial de uma partição.

Passaram3 testes novos,3 da entrega de estratégias de arestas e18 testes existentes: **24 testes, zero falhas/ignorados**. Os dados dos fixtures não são contabilizados como testes independentes. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

A referência Docker terminou e produziu o CSV; houve aviso de hostname do logger Spark no container sem rede, preservado no log, sem interromper a geração. Evidências e resumo em `target/project_audit/2026-12-21-graph-vertex-hash/`.

## Continuação

Atribuição e buckets continuam locais. Permanecem scheduler/shuffle GraphX distribuídos, mensagens/Pregel nos executores, replicação e recuperação remotas. O motor não chama JVM para realizar esse particionamento; Java foi somente o oráculo do teste. Esta tarefa não altera SQL/Connect ou os arquivos de overflow reservados ao Claude.
