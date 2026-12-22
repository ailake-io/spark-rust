# Cache após transformações GraphX — 2026-12-22

Ajustei o estado local de persistência retornado por `Graph::map_vertices`, `map_vertices_to`, `map_edges`, `map_triplets` e `map_triplets_with_fields`. Antes, os mapas de vértices/arestas/triplets zeravam as duas flags, divergindo do StorageLevel observado no Spark 4.3.0.

## Oráculo Spark 4.3.0

Executei `Graph` e `Graph.fromEdges` em `local[2]` usando a imagem oficial Docker 4.3.0, limitada a 1 CPU e 2 GiB. Cada transformação usou uma instância nova para impedir que o cache de uma operação anterior contaminasse a observação. O teste lê `vertices.getStorageLevel` e `edges.getStorageLevel` sem materializar ações.

| Construção/transformação | Vertices em cache | Arestas em cache |
| --- | --- | --- |
| `Graph(vertices, edges, default)` | sim | sim |
| `mapVertices` com tipo preservado | sim | não |
| `mapVertices` com tipo alterado | sim | sim |
| `mapEdges`, tipo igual ou alterado | estado original | não |
| `mapTriplets`, inclusive `TripletFields.Src` | sim | não |
| `Graph.fromEdges` | não | sim |
| `fromEdges.mapVertices`, tipo preservado | sim | não |
| `fromEdges.mapVertices`, tipo alterado | sim | sim |
| `fromEdges.mapEdges` | não | não |
| `fromEdges.mapTriplets` | sim | não |

## Implementação e validação

Rust não sobrecarrega métodos pelo tipo de retorno da closure. Separei as duas rotas: `map_vertices` mantém `V`; `map_vertices_to` produz `W`. A primeira marca somente vertices; a segunda marca vertices e arestas, conforme os caminhos distintos do GraphX 4.3.0. `map_edges` conserva a flag das vertices e deixa a nova coleção de arestas sem persistência; `map_triplets` marca vertices e deixa as novas arestas sem persistência.

O teste focal `graph_transform_cache_metadata_matches_spark_4_3_0` passou **1/1**. A suíte completa `engine-graph` passou **109/109**, sem falhas ou ignorados. `rustfmt --check` passou nos arquivos Rust tocados. `cargo fmt --all --check` apontou formatação preexistente em outras crates (incluindo `engine-connect` e `engine-sql`); não formatei nem alterei esses arquivos compartilhados. `git diff --check` passou.

Referência permanente: `crates/engine-graph/tests/reference/GraphTransformCacheReference.scala`; fixture: `crates/engine-graph/tests/fixtures/graph_transform_cache_4_3_0.json`; teste focal: `crates/engine-graph/tests/graph_transform_cache_lifecycle.rs`. Evidências do oráculo e da suíte: `target/project_audit/2026-12-22-graph-transform-cache/`.

As flags continuam sendo metadados locais: não executam persistência física, spill, materialização, StorageLevel configurável ou cache distribuído. O compartilhamento de flags entre aliases da VertexRDD e efeitos de cache/unpersist em origem/resultado foi fechado na entrega seguinte; ver [`graph-shared-cache-lifecycle-2026-12-22.md`](graph-shared-cache-lifecycle-2026-12-22.md).
