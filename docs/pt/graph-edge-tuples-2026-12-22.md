# `Graph.fromEdgeTuples` no GraphX — 2026-12-22

`Graph.fromEdgeTuples` do Spark 4.3.0 foi comparado em Docker (`local[2]`) ao novo `Graph::from_edge_tuples` local.

## Resultado

Sem estratégia de unicidade, Spark e Rust mantiveram as oito entradas, cada uma com atributo `1`. Com `uniqueEdges` habilitado, as quatro estratégias (`EdgePartition1D`, `EdgePartition2D`, `RandomVertexCut` e `CanonicalRandomVertexCut`) produziram o mesmo multiconjunto de cinco arestas. Os pares `1→2`, `2→2` e `9→-1` ficaram com contagem `2`; a reversa `2→1` permaneceu separada; `Long.MinValue→9` permaneceu com contagem `1`. Todos os endpoints receberam o valor default. As duas formas com entrada vazia produziram grafos vazios.

O Rust aceita `Option<PartitionStrategy>`, como o Spark. Como a saída `Graph` local não guarda metadados RDD, qualquer estratégia com `Some` habilita a contagem por par dirigido; o valor não depende da estratégia porque cópias exatas dos mesmos endpoints sempre são agrupadas juntas. A sequência das arestas agregadas é ordenada localmente por `(src_id, dst_id)`.

## Validação e limites

O teste focal passou **1/1** e a suíte `engine-graph` passou **73/73 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram. O build usou `target/graph-parity71`.

Referência/fixture/teste: `crates/engine-graph/tests/reference/GraphEdgeTuplesReference.scala`, `crates/engine-graph/tests/fixtures/graph_edge_tuples_4_3_0.json` e `crates/engine-graph/tests/graph_edge_tuples.rs`. O oracle e o log estão em `target/project_audit/2026-12-22-graph-edge-tuples/`.

A implementação não cria partições RDD e não reproduz o layout de `EdgeRDD`, scheduling, shuffle, armazenamento ou serialização Spark. Fonte: [`Graph.fromEdgeTuples` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala).
