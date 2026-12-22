# Estado de cache compartilhado no GraphX — 2026-12-22

A implementação anterior guardava flags `bool` por valor. Transformações que preservam uma VertexRDD ou um clone de Graph podiam divergir do Spark: alterar persistência pelo resultado não atualizava a origem que referencia a mesma coleção.

## Observações no Spark 4.3.0

O oráculo Docker oficial executou Spark 4.3.0 em `local[2]`, com limite de 1 CPU e 2 GiB. Cada caso começou em `Graph.fromEdges`, cujos vértices iniciam sem persistência e as arestas com persistência.

- `mapVertices` com tipo preservado marca a VertexRDD de entrada e retorna vértices cacheados; o EdgeRDD retornado é novo e não cacheado.
- `mapVertices` com tipo diferente deixa a origem como estava e retorna vértices e arestas cacheados.
- `mapTriplets`, inclusive com `TripletFields.Src`, marca a VertexRDD de entrada. O resultado e a origem observam a mesma persistência de vértices; `unpersistVertices` no resultado limpa a origem. As arestas do resultado são novas e não cacheadas.
- `mapEdges` mantém a persistência inicial das vertices compartilhadas; as novas arestas começam sem cache. Chamar `cache` no resultado persiste as vertices também na origem; `unpersistVertices` no resultado limpa somente essa coleção compartilhada, e as arestas da origem continuam persistidas.
- Referências a um mesmo Graph compartilham o estado: `cache`, `unpersistVertices` e `unpersist` são visíveis pelos aliases.

A referência e a fixture cobrem **17 estados**. A tabela JSON está em `crates/engine-graph/tests/fixtures/graph_shared_cache_4_3_0.json`.

## Implementação e validação

`Graph` agora mantém cada flag em `Arc<AtomicBool>`. `Clone` compartilha os handles, como os wrappers GraphX que retêm os mesmos RDDs. `map_edges`, `map_triplets` e `map_triplets_with_fields` mantêm o handle das vertices; o cache de entrada causado por `mapVertices` do mesmo tipo ou `mapTriplets` aparece na origem. Transformações que criam uma coleção nova recebem uma flag própria.

O teste focal passou **1/1** e a suíte completa de `engine-graph` passou **110/110**, sem falhas/ignorados. `cargo fmt -p engine-graph -- --check`, `git diff --check` e os CSVs passaram; target ficou em **128 GB**, abaixo de 150 GB. A referência está em `crates/engine-graph/tests/reference/GraphSharedCacheReference.scala`; logs em `target/project_audit/2026-12-22-graph-shared-cache/`.

As flags ainda descrevem intenção de persistir localmente. Não materializam blocos, não implementam spill/replicação e não modelam níveis de StorageLevel.
