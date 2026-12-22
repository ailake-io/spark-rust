# Continuação de PageRank a partir do resultado anterior — 2026-12-22

Foi adicionada a sobrecarga local `Graph::page_rank_with_previous`, equivalente a `GraphOps.staticPageRank(numIter, resetProb, prePageRank)` do Spark 4.3.0. Ela continua a computação usando os ranks, vértices e arestas ponderadas de `prePageRank`; normaliza o resultado final para soma dos ranks igual ao número de vértices.

Spark valida somente se o grafo recebido e `prePageRank` têm a mesma quantidade de vértices. Ele não compara os IDs. Medimos também uma entrada com IDs e topologia diferentes, e a saída continuou usando o grafo anterior. O Rust segue esse contrato e informa a contagem esperada/recebida em `GraphError::PageRankVertexCountMismatch`. A mensagem coincide; a classe local não é `IllegalArgumentException` JVM.

## Validação

A referência `crates/engine-graph/tests/reference/PreviousPageRankReference.scala` executa o método real no Spark 4.3.0 em Docker (`local[2]`). O fixture contém quatro casos: continuar três rodadas de um PageRank anterior de duas rodadas; continuar usando um grafo anterior com IDs, arestas e pesos diferentes; grafo vazio; e erro por contagem de vértices diferente. Os dois casos com resultados numéricos coincidiram dentro de `1e-10 × max(1, |esperado|)`; IDs, arestas e pesos coincidiram. A mensagem de erro também coincide.

O teste focal `previous_page_rank` passou **2/2**, incluindo rejeição de parâmetros inválidos. A suíte completa `engine-graph` passou **76/76**, com zero falhas e zero testes ignorados. Logs e saída do oráculo estão em `target/project_audit/2026-12-22-graph-page-rank-previous/`. A sobrecarga continua uma estrutura local em memória; RDD, shuffle, cache distribuído, scheduling e recuperação de tarefas continuam fora deste método.

Fontes: [`GraphOps.staticPageRank` no Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/GraphOps.scala) e [`PageRank.runWithOptionsWithPreviousPageRank`](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/lib/PageRank.scala).
