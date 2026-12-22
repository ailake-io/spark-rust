# Builder GraphX com merge de vértices — 2026-12-22

`Graph::from_vertices_and_edges_with_merge(vertices, edges, default, merge)` cobre localmente a construção equivalente a `VertexRDD(vertices, edges, defaultVal, mergeFunc)`: combina atributos explícitos duplicados, conserva vértices isolados e cria endpoints ausentes com o valor default. O callback de merge deve ser associativo e comutativo, como requer o Spark.

## Validação com Spark 4.3.0

O oracle usou `VertexRDD` sobre `EdgeRDD.fromEdges` e comparou quatro casos: IDs explícitos duplicados e merge por soma (`10 + 3 = 13`), extremos `Long`, defaults em endpoints ausentes, arestas paralelas e self-loop; grafo com apenas edges; duplicatas sem edges; e entradas vazias. As atribuições finais de vértices e as listas de arestas coincidiram.

O teste focado passou (1/1). O teste valida que atributos explícitos duplicados são combinados antes de adicionar defaults e que defaults não alteram atributos explícitos existentes.

## Limites

O builder consome iteradores locais e constrói estruturas em memória. Não faz o shuffle de `VertexRDD.apply`, não cria `RoutingTablePartition`, não preserva uma identidade de índice GraphX e não agenda execução distribuída. Uma função não associativa ou não comutativa não tem garantia de mesmo resultado que Spark, que exige essas propriedades.

Fixture: `crates/engine-graph/tests/fixtures/graph_vertex_merge_4_3_0.json`. Evidência do oracle: `target/project_audit/2026-12-22-graph-vertex-merge/`. Fontes: [VertexRDD.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala) e [EdgeRDD.scala](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/EdgeRDD.scala).
