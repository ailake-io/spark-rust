# Graph.outerJoinVertices GraphX — 2026-12-22

`Graph.outerJoinVertices` foi executado no Spark 4.3.0 real em Docker (`local[2]`) e comparado com `Graph::outer_join_vertices` em Rust.

## Casos e resultado

A fixture contém três resultados. O primeiro atualiza vértices existentes, inclui IDs extras no RDD de atualização e deixa dois vértices sem correspondência. O segundo usa tabela vazia. O terceiro usa grafo vazio e uma atualização órfã. O diferencial confirmou que GraphX chama a função para todo vértice existente com `None` nos casos sem correspondência, ignora IDs que não estão no grafo e preserva todos os vértices originais. A mudança de tipo do atributo de `i32` para `String` também coincidiu.

As cinco arestas de entrada permaneceram intactas, incluindo a direção, o self-loop e duas arestas paralelas com atributos diferentes. O grafo vazio continuou vazio. O teste cobre IDs negativos, `Long.MinValue` e `Long.MaxValue`.

A implementação Rust existente já coincidia com os valores. O cache foi tratado depois na entrega135, quando os métodos foram separados por tipo de saída: `outer_join_vertices` preserva `V` e `outer_join_vertices_to` produz outro tipo. Veja [`graph-join-cache-lifecycle-2026-12-22.md`](graph-join-cache-lifecycle-2026-12-22.md). O contrato de left join e a função chamada para todos os vértices estão descritos na [interface Graph.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala).

## Testes e limites

O diferencial focal passou **1/1 teste**. A suíte de `engine-graph` passou **50 testes, zero falhas e zero ignorados**; `cargo fmt -p engine-graph -- --check` passou. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

Script, fixture e teste ficam em `crates/engine-graph/tests`; logs e saída do Spark ficam em `target/project_audit/2026-12-22-graph-outer-join/`. A comparação verifica semântica local e não mede distribuição, particionamento, índices VertexRDD nem shuffle do GraphX.
