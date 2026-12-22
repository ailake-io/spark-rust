# GraphLoader.edgeListFile — 2026-12-22

Foi acrescentado `GraphLoader::edge_list_file` para ler listas de arestas do sistema de arquivos local sem Hadoop ou JVM. `edge_list_file_with_canonical_orientation` oferece a opção de orientar cada aresta com `src <= dst`.

## Semântica medida no Spark 4.3.0

Cada linha de dados usa dois IDs `Long`; campos posteriores são ignorados. Linhas vazias e linhas que começam por `#` são ignoradas. Vértices e arestas recebem atributo `1`, arestas paralelas e self-loops são mantidos, e um arquivo vazio produz grafo vazio. A orientação canônica troca endpoints quando `src > dst`. O estado observado nos builders Spark é vértices sem cache e arestas em cache, que o helper local também representa.

Os erros observados para linha com um só ID, ID inválido, espaço inicial e linha apenas com espaços foram reproduzidos nas mensagens. As classes de erro continuam diferentes: o Rust retorna `GraphError`, enquanto Spark encapsula exceções Java em falha de tarefa.

## Validação

`GraphLoaderEdgeListReference.scala` executou sete casos no Spark 4.3.0/Docker (`local[2]`): três saídas (incluindo IDs `Long` extremos, paralelas, campos extras, comentários, arquivo vazio e orientação canônica) e quatro entradas inválidas. Os três testes focados passaram; a suíte completa `engine-graph` passou **84/84**, sem falhas ou ignorados. `cargo fmt -p engine-graph -- --check`, `git diff --check` e os CSVs de compatibilidade passaram. Fixture e teste ficam em `crates/engine-graph/tests`; o oráculo e seus logs ficam em `target/project_audit/2026-12-22-graph-edge-list-loader/`.

## Limites locais

O leitor aceita apenas caminhos de arquivos locais. Não implementa `SparkContext`, Hadoop/HDFS/URI, `numEdgePartitions`, armazenamento RDD configurável nem execução distribuída. Esses limites mantêm esta implementação no motor Rust; Hadoop e integrações que exigem JVM continuam reservados ao plugin.

Fonte: [GraphLoader.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphLoader.scala).
