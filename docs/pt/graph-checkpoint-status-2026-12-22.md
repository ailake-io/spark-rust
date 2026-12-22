# Estado de checkpoint de Graph

Data: 2026-12-22. Oracle: `apache/spark:4.3.0` em Docker, local mode, limitado a 1 CPU e 2 GiB; o cluster kind do Claude não foi alterado.

## Semântica medida no Spark 4.3.0

Foi criado um Graph com três partições de vértices, duas partições de arestas, quatro vértices (um isolado) e duas arestas. Depois de `Graph.checkpoint()`, foram consultados o estado e a lista de arquivos antes das ações, após `edges.count()` e após `vertices.count()`.

| Etapa | `isCheckpointed` | Arquivos em `getCheckpointFiles` |
| --- | --- | ---: |
| Antes de marcar | false | 0 |
| Depois de `checkpoint()` | false | 0 |
| Depois de materializar arestas | false | 1 |
| Depois de materializar vértices | true | 2 |

GraphX marca os dois RDDs e deixa cada checkpoint ser materializado pela próxima ação. `GraphImpl.isCheckpointed` só retorna true quando os RDDs de vértices e arestas estão checkpointed; `getCheckpointFiles` lista os caminhos disponíveis.

## Implementação local

`Graph::checkpoint_to_dir` já gravava ambos os conjuntos em JSON Lines. Agora, depois que `vertices.jsonl`, `edges.jsonl` e `_SUCCESS` forem escritos com sucesso, `Graph::is_checkpointed` retorna true e `get_checkpoint_files` devolve os dois caminhos, nessa ordem. O estado é compartilhado pelos clones, não é copiado para graphs transformados e não é restaurado ao carregar os arquivos com `from_checkpoint_dir`.

A escrita é síncrona: após `checkpoint_to_dir` retornar, ambos os arquivos já existem. Um erro antes de gravar `_SUCCESS` não marca o graph como checkpointed, mesmo que os dois JSONL já tenham sido escritos. O teste cobre esse caso parcial, grafo vazio, clone, transformação e reload.

## Validação e limite

O oracle está reproduzido em `crates/engine-graph/tests/reference/GraphCheckpointReference.scala`; os estados esperados estão em `crates/engine-graph/tests/fixtures/graph_checkpoint_lifecycle_4_3_0.json`. Os dois testes focais passaram. A suíte completa `engine-graph` passou 107/107, sem falhas ou ignorados; `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

O lifecycle local coincide no estado final, na quantidade de componentes e no conjunto de arquivos, mas não nos estados intermediários. O formato usa codecs chamados pelo usuário e JSON Lines local; não reproduz a serialização de RDD, remoção de lineage, ações distribuídas, materialização lazy por componente nem HDFS. A API local existente permanece `checkpoint_to_dir`; não há SparkContext Rust que defina um diretório global.

Evidência do Docker: `target/project_audit/2026-12-22-graph-checkpoint/spark-reference.log`.

## Fontes Spark 4.3.0

- [`Graph.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala): contrato público de checkpoint, status e arquivos.
- [`GraphImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala): marca os RDDs de vertices/edges, status conjunto e coleta os paths disponíveis.
- [`RDD.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/core/src/main/scala/org/apache/spark/rdd/RDD.scala): checkpoint é lazy e materializado durante ações.
