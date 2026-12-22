# `Graph.mask` no GraphX — 2026-12-22

`Graph.mask` foi executado no Apache Spark 4.3.0 em Docker (`local[2]`) e comparado com `Graph::mask` em Rust.

## Resultado

O caso principal cruza vértices e arestas dirigidas em grafos com atributos diferentes. O resultado manteve os vértices em comum e as arestas do grafo esquerdo cujo par `(srcId, dstId)` existe no outro grafo. Atributos e duplicatas vieram do grafo esquerdo; o self-loop foi preservado. Uma aresta presente apenas na direção inversa não entrou no resultado, assim como arestas sem par correspondente e IDs exclusivos de cada lado.

O segundo caso usa uma máscara com um vértice e nenhuma aresta: o resultado contém esse vértice com o atributo original do grafo esquerdo, sem arestas. A implementação Rust existente coincidiu com os dois resultados; não foi necessário alterar código de produção.

Para o oráculo, ambos os grafos foram normalizados com `RandomVertexCut` e duas partições. GraphX executa o `innerJoin` de arestas por partição; os testes locais verificam o contrato lógico e não reproduzem layout, alinhamento de partições, shuffle ou execução distribuída dos `EdgeRDD`s. O contrato documentado de `mask` está na [interface Graph.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala).

## Validação

O diferencial focal passou **1/1 teste**. A suíte completa de `engine-graph` passou **52/52 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` também passou.

O script Scala e a fixture versionada estão em `crates/engine-graph/tests/reference/GraphMaskReference.scala` e `crates/engine-graph/tests/fixtures/graph_mask_4_3_0.json`. Saída, log do Spark e cópia de execução ficam em `target/project_audit/2026-12-22-graph-mask/`.
## Complemento: ciclo de cache

`mask` cria coleções novas sem cache e não compartilha flags com a origem nem com o grafo de máscara. Veja o diferencial de aliases em [`graph-transform-cache-lifecycle-2026-12-22.md`](graph-transform-cache-lifecycle-2026-12-22.md).
