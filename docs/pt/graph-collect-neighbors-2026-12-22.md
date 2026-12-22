# GraphOps.collectNeighbors GraphX — 2026-12-22

`GraphOps.collectNeighbors` do Spark 4.3.0 foi medido em Docker (`local[2]`) e comparado com `Graph::collect_neighbors`.

## Resultados

A referência verificou as direções In, Out e Either sobre cinco vértices, incluindo um isolado e `Long.MaxValue`, e cinco arestas com paralelas, self-loop e direção reversa. As listas de `(neighborId, vertexAttr)` coincidiram em todas as direções. A contagem de paralelas é preservada. No modo Either, o self-loop aparece duas vezes: a mensagem é enviada uma vez como vizinho de origem e uma vez como vizinho de destino. O vértice isolado permanece no resultado com lista vazia.

O caso `EdgeDirection.Both` confirma que GraphX lança `SparkException` com a mensagem `collectEdges does not support EdgeDirection.Both. UseEdgeDirection.Either instead.` Rust agora representa `Both` e retorna `GraphError::UnsupportedEdgeDirection` com a mesma mensagem. A classe do erro é nativa Rust e não replica a classe JVM.

Antes, o enum Rust não expunha `Both` e `collect_neighbors` devolvia o mapa diretamente. Agora seu retorno é `Result<BTreeMap<...>, GraphError>`; callers existentes devem tratar o resultado com `?`, `unwrap()` ou match. Os três modos válidos mantêm o mesmo conteúdo.

## Testes e limites

O diferencial passou **1/1 teste focal** e a suíte completa `engine-graph` passou **51 testes, zero falhas e zero ignorados**. `cargo fmt -p engine-graph -- --check` passou. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

A referência oficial está em [GraphOps.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala). Script, fixture e teste ficam em `crates/engine-graph/tests`; os logs e a saída do oráculo ficam em `target/project_audit/2026-12-22-graph-collect-neighbors/`. O algoritmo Rust segue em memória local; o diferencial não cobre agregação/shuffle distribuídos nem ordenação global de arrays em RDD.
## Complemento: lifecycle de cache

`collectNeighbors` cacheia os vértices da origem por seu caminho `aggregateMessages`; o resultado inicia sem cache. `EdgeDirection.Both` falha antes dessa chamada e não muda a origem. Detalhes em [`graph-aggregate-cache-lifecycle-2026-12-22.md`](graph-aggregate-cache-lifecycle-2026-12-22.md).
