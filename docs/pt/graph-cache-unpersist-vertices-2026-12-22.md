# Estado de cache GraphX e unpersist de vértices — 2026-12-22

`Graph::unpersist_vertices` agora limpa o estado local dos vértices sem alterar o estado das arestas. `Graph::cache` e `persist` marcam ambos; `unpersist` limpa ambos. `Graph::is_cached` é true quando os dois componentes estão marcados. Os getters `is_vertices_cached` e `is_edges_cached` permitem inspecionar o estado separado.

## Estados iniciais medidos no Spark 4.3.0

O oráculo examinou `RDD.getStorageLevel` para os três builders. `Graph(vertices, edges, default)` inicia com vértices e arestas persistidos. `Graph.fromEdges` e `Graph.fromEdgeTuples` iniciam com as arestas persistidas, mas os vértices ainda sem persistência. O Rust reflete esses metadados nos builders correspondentes: `from_vertices_and_edges` marca ambos; `from_edges` e `from_edge_tuples` marcam apenas arestas. `Graph::try_new` é o construtor estrito local e começa sem persistência; não corresponde a um dos builders GraphX medidos.

Após `cache`, os dois níveis ficam ativos. `unpersistVertices` limpa só o nível de vértices; `unpersist` limpa ambos; `persist` volta a marcar ambos. As sete observações coincidiram com o fixture Spark.

## Validação e limite

`GraphCacheReference.scala` executa Spark 4.3.0 real em Docker (`local[2]`). O teste `graph_cache_lifecycle` passou **1/1** e a suíte completa `engine-graph` passou **77/77**, sem falhas nem ignorados. Fixture, referência e logs estão em `crates/engine-graph/tests` e `target/project_audit/2026-12-22-graph-cache-unpersist-vertices/`.

Esses flags representam apenas a intenção de persistência no grafo Rust já materializado em memória. Não oferecem `StorageLevel` configurável, armazenamento em disco, replicação, blocking unpersist nem redução de recomputação como os RDDs Spark. O runtime GraphX distribuído continua ausente.

Fontes: [`Graph` e seus builders no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala) e [`GraphImpl` de cache e unpersist](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala).
