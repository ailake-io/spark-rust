# Edge partition layout local de Graph — 2026-12-22

## Implementação

`Graph::from_partitioned` passa a guardar o ID de edge partition associado a cada edge, sem manter outra cópia dos payloads. `Graph::edge_rdd(n)` reconstitui as mesmas partições quando `n` corresponde ao layout salvo; se o chamador pede outro número, usa o caminho local `EdgePartition1D` existente.

As transformações que mantêm as edges preservam os IDs: mapeamentos de atributos, joins, algoritmos, `reverse` e `map_triplets`. `subgraph` e `mask` conservam os IDs das edges restantes. `group_edges` combina edges dentro de cada partição e mantém a partição resultante. As tabelas de roteamento também continuam como metadata da VertexRDD nessas operações, como GraphX; entradas antigas podem permanecer após filtros de edge, mas atributos de vértices removidos não são enviados. `convert_to_canonical_edges` continua sem layout anterior porque o Spark reduz por chave e constrói outro Graph.

## Verificação Spark 4.3.0

O oracle Docker foi executado em `local[2]`, com quatro partições `EdgePartition1D`, edges paralelas, self-loop, destinos repetidos e filtros de vértice/edge. O fixture verifica partições e shipping source/destination para o grafo original, reverse, subgraph, mask e groupEdges. A observação do Spark mostra que essas cinco operações preservam os IDs de partição; `subgraph`/`mask`/`groupEdges` retêm a routing table da VertexRDD de origem, enquanto envio de atributo ignora IDs sem valor após o filtro.

O teste focal passou **3/3** (dois testes de agregação/rotas e um novo de layout). A suíte `engine-graph` passou **117/117 em 66 grupos**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check`, `git diff --check` e validação CSV passaram. Logs do Spark e Cargo: `target/project_audit/2026-12-22-graph-edge-partition-layout/`.

## Limite restante

O layout e routing são metadata local. O motor não executa shuffle, replicação remota, scheduler ou recovery distribuído. `Graph::edge_rdd(n)` com contagem diferente do layout salvo recompõe localmente via `EdgePartition1D`; a tabela Graph não muda nesse pedido de view.

Fonte verificada: [`GraphImpl.scala` do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/GraphImpl.scala), [`EdgeRDDImpl.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/impl/EdgeRDDImpl.scala) e [`GraphOps.scala`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala).

