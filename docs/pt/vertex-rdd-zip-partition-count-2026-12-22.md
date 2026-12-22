# VertexRDD zip joins e contagem de partições — 2026-12-22

A documentação Scala declara que `leftZipJoin` e `innerZipJoin` devem receber `VertexRDD`s com o mesmo índice. O oracle no Spark 4.3.0 mostrou um contrato runtime mais permissivo: instâncias independentes com a mesma contagem de partições funcionaram, inclusive quando tinham conjuntos de IDs diferentes. As saídas de ambos os zip joins foram comparadas.

Com três partições no lado esquerdo e duas no direito, ambos os métodos falharam com `IllegalArgumentException: Can't zip RDDs with unequal numbers of partitions: List(3, 2)`. A fixture guarda os seis casos aceitos e os dois erros observados. O Rust agora devolve `GraphError::VertexRddPartitionCountMismatch` com a mesma mensagem quando as duas contagens locais são conhecidas e diferem. A checagem Rust ocorre na chamada da transformação; Spark detecta o erro ao executar a dependência.

O teste focado passou (1/1) e a suíte completa `engine-graph` passou **97/97**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e integridade dos CSVs também passaram.

## Limites

`None` em `num_partitions` significa que o RDD local não conhece sua contagem e, portanto, não compara essa entrada. O `VertexRDD` local continua sem índice compacto GraphX ou routing tables; este teste cobre lookup por ID e a incompatibilidade de contagem de partições. O teste não prova paridade de plano físico ou custo de execução.

Fixture: `crates/engine-graph/tests/fixtures/vertex_rdd_index_identity_4_3_0.json`. Evidência: `target/project_audit/2026-12-22-vertex-rdd-index-identity/`. Fontes: [VertexRDD.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala) e [VertexRDDImpl.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/VertexRDDImpl.scala).
