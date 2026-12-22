# GraphGenerators GraphX — 2026-12-22

A comparação executou `org.apache.spark.graphx.util.GraphGenerators` no Spark 4.3.0 real, em Docker com `local[2]`, e comparou os resultados com `engine-graph`.

## Casos e resultado

Foram medidos 16 resultados: 11 chamadas a `gridGraph` e 5 a `starGraph`. As grades cobrem dimensões negativas, zero em uma ou nas duas dimensões, uma célula, uma linha, uma coluna e retângulos de tamanhos diferentes. As estrelas cobrem contagens -1, 0, 1, 2 e 5. Nos 16 resultados, coincidiram o conjunto de vértices, os atributos, a direção e os extremos das arestas e os atributos das arestas.

O teste encontrou uma diferença de produção em `starGraph(1)`: GraphX retorna grafo vazio, mas Rust criava o vértice 0 isolado. A API Rust foi ajustada para omitir vértices quando não existem arestas; entradas negativas também retornam grafo vazio, conforme observado no Spark. As assinaturas genéricas continuam aceitando chamadas positivas existentes com tipos inteiros como `usize`.

## Testes

A suíte completa de `engine-graph` passou **46 testes, com zero falhas e zero ignorados**. O teste diferencial percorre os 16 resultados do fixture e verifica topologia e atributos. Comando executado: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

O script de referência, fixture e teste ficam em `crates/engine-graph/tests`. Logs e respostas do oráculo ficam em `target/project_audit/2026-12-22-graph-generators/`.

## Gaps restantes

Esta validação cobre somente `gridGraph` e `starGraph`. `random_graph` é um helper local sem equivalente com esse nome na API GraphX. As implementações Rust de `log_normal_graph` e `rmat_graph` ainda não têm paridade exata com os geradores Spark para streams aleatórios semeados, particionamento e construção/layout de vértices. Esses itens seguem abertos; esta tarefa não declara `GraphGenerators` totalmente compatível. Os limites locais de tamanho também são uma proteção do runtime Rust e podem divergir dos limites de uma execução distribuída Spark.

O target mediu aproximadamente **152,4 GB** ao final, e havia um servidor Spark Connect do Claude ativo. Os artefatos compartilhados foram preservados para não interferir com essa execução; a limpeza deve ocorrer depois que os processos do projeto terminarem.
