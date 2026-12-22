# Cache nas junções de vértices GraphX — 2026-12-22

Validei os estados de cache de `joinVertices` e `outerJoinVertices` após comparar os dados resultantes em entregas anteriores. O Spark escolhe caminhos diferentes conforme o tipo do atributo resultante.

## Oráculo Spark 4.3.0

O teste Docker usou a imagem oficial Spark 4.3.0, `local[2]`, limite de 1 CPU/2 GiB e um `Graph.fromEdges` novo por caso. A origem começa com vertices não persistidas e arestas persistidas.

| Operação | Estado de cache da origem após a chamada | Estado do grafo retornado |
| --- | --- | --- |
| `outerJoinVertices`, tipo preservado | vertices e arestas | vertices apenas |
| `outerJoinVertices`, tipo alterado | arestas apenas | vertices e arestas |
| `joinVertices` | vertices e arestas | vertices apenas |

O tipo preservado chama `vertices.cache()`, cria/cacheia uma nova VertexRDD e monta uma nova vista de edges sem cache. O tipo alterado usa o caminho GraphImpl que persiste ambas as coleções da saída e não altera a persistência da origem.

## Implementação e validação

Separei `outer_join_vertices` (mantém `V`) e `outer_join_vertices_to` (produz `W`), seguindo a separação Rust criada para `map_vertices`/`map_vertices_to`. `join_vertices` usa a rota de mesmo tipo. A rota preservada compartilha a flag de cache de vertices com a origem e cria flags próprias para o resultado.

O teste focal passou **1/1**; os testes existentes de valores e edges de `outerJoinVertices` também passaram. A suíte completa `engine-graph` passou **111/111**, sem falhas ou ignorados. Os CSVs mantêm 164 e 1.948 linhas com sete campos; target ficou em **129 GB** (<150 GB). Referência, fixture e teste estão em `crates/engine-graph/tests`; evidências em `target/project_audit/2026-12-22-graph-join-cache/`.

A persistência segue como metadado local. Join/shuffle/índice distribuído, serializers e materialização dos RDDs continuam ausentes.
