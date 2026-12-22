# `TripletFields` no GraphX — 2026-12-22

`Graph.mapTriplets` e `Graph.aggregateMessages` do Spark 4.3.0 foram executados em Docker (`local[2]`) e comparados aos métodos locais com seleção de campos.

## Resultado

Os oito arranjos de flags (`None`, `EdgeOnly`, `Src`, `Dst`, `SrcDst`, `SrcEdge`, `DstEdge`, `All`) coincidiram em ambos os métodos. O grafo tinha uma aresta paralela, uma reversa, um self-loop, uma cadeia e um vértice isolado. As mensagens enviadas aos dois extremos preservaram multiplicidade; o self-loop produziu duas mensagens para o mesmo vértice. No grafo vazio, `mapTriplets` não produziu arestas e `aggregateMessages` não produziu entradas.

Spark retornou `null` para atributos de vértices omitidos. O payload da aresta continuou acessível inclusive com `TripletFields.None` e quando `useEdge=false` foi passado no construtor; esse comportamento foi medido nos callbacks de `mapTriplets` e `aggregateMessages`.

Rust agora expõe `TripletFields`, `EdgeTripletView`, `map_triplets_with_fields` e `aggregate_messages_with_fields`. Os atributos de vértice não selecionados são `None`, explicitando a ausência com segurança; o payload da aresta permanece presente. As APIs antigas de triplet completo continuam disponíveis. A seleção local não reduz dados carregados, pois o grafo já está materializado em memória.

## Validação e limites

O teste focal passou **1/1** e a suíte completa de `engine-graph` passou **70/70 testes**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check` e `git diff --check` passaram.

Referência/fixture/teste: `crates/engine-graph/tests/reference/TripletFieldsReference.scala`, `crates/engine-graph/tests/fixtures/triplet_fields_4_3_0.json` e `crates/engine-graph/tests/triplet_fields.rs`. A saída do oracle e o log estão em `target/project_audit/2026-12-22-graph-triplet-fields/`. O algoritmo local não reproduz joins de VertexRDD, placement de EdgeRDD, shuffle ou agendamento distribuído. Fonte: [Graph.scala no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/Graph.scala) e [TripletFields.java no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/java/org/apache/spark/graphx/TripletFields.java).
## Complemento: tipo de resultado

`aggregate_messages_with_fields` agora retorna `VertexRDD` local, contendo somente IDs que receberam mensagens; a versão eager `aggregate_messages_with_fields_map` mantém o retorno `BTreeMap`. O conteúdo foi revalidado contra Spark. Como `Graph` ainda não guarda o particionador/índice GraphX, o `VertexRDD` local tem partições/routing desconhecidos; detalhes em [`graph-aggregate-messages-vertex-rdd-2026-12-22.md`](graph-aggregate-messages-vertex-rdd-2026-12-22.md).
