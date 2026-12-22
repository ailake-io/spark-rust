# Edge partition layout local de Graph — 2026-12-22

## Implementação

`Graph::from_partitioned` passa a guardar o ID de edge partition associado a cada edge, sem manter outra cópia dos payloads. `Graph::from_partitioned_with_vertex_partitions` aceita separadamente a contagem da VertexRDD quando ela difere da contagem de edge partitions. `Graph::edge_rdd(n)` reconstitui as mesmas partições quando `n` corresponde ao layout salvo; se o chamador pede outro número, usa o caminho local `EdgePartition1D` existente.

As transformações que mantêm as edges preservam os IDs: mapeamentos de atributos, joins, algoritmos, `reverse` e `map_triplets`. `subgraph` e `mask` conservam os IDs das edges restantes. `group_edges` combina edges dentro de cada partição e mantém a partição resultante. As tabelas de roteamento também continuam como metadata da VertexRDD nessas operações, como GraphX; entradas antigas podem permanecer após filtros de edge, mas atributos de vértices removidos não são enviados. `convert_to_canonical_edges` não conserva a posição anterior: reduz por par canônico e reconstrói o layout pelo hash das chaves, quando a contagem local de edge partitions é conhecida. A tabela de rotas é recalculada com a contagem de vertex partitions retida. O diferencial está em [`graph-canonical-edge-routing-2026-12-22.md`](graph-canonical-edge-routing-2026-12-22.md).

## Verificação Spark 4.3.0

O oracle Docker foi executado em `local[2]`, com quatro partições `EdgePartition1D`, edges paralelas, self-loop, destinos repetidos e filtros de vértice/edge. O fixture verifica partições e shipping source/destination para o grafo original, reverse, subgraph, mask e groupEdges. A observação do Spark mostra que essas cinco operações preservam os IDs de partição; `subgraph`/`mask`/`groupEdges` retêm a routing table da VertexRDD de origem, enquanto envio de atributo ignora IDs sem valor após o filtro.

O teste focal passou **3/3** (dois testes de agregação/rotas e um novo de layout). Na entrega143, o teste de canonicalização e roteamento passou **1/1** e a suíte `engine-graph` passou **118/118 em 67 grupos**, sem falhas ou ignorados; fmt e diff-check passaram. Logs da entrega142: `target/project_audit/2026-12-22-graph-edge-partition-layout/`; da entrega143: `target/project_audit/2026-12-22-graph-canonical-edge-routing/`.

## Limite restante

O layout e routing são metadata local. O motor não executa shuffle, replicação remota, scheduler ou recovery distribuído. `Graph::edge_rdd(n)` com contagem diferente do layout salvo recompõe localmente via `EdgePartition1D`; a tabela Graph não muda nesse pedido de view. A canonicalização atribui novo layout pelo hash de pares canônicos quando há contagem conhecida, sem materializar um shuffle.

Fonte verificada: [`GraphImpl.scala` do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala), [`EdgeRDDImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/EdgeRDDImpl.scala) e [`GraphOps.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala).

