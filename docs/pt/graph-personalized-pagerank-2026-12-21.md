# PageRank personalizado de uma fonte em Rust — 2026-12-21

O `engine-graph` agora oferece `page_rank_personalized(iterations, reset_probability, source_id)` e `page_rank_personalized_until_convergence(tolerance, reset_probability, max_iterations, source_id)`. Correspondem ao GraphX PageRank.runWithOptions e runUntilConvergenceWithOptions com Some(source_id).

A massa inicial e o retorno são específicos da fonte. A execução fixa reinjeta reset somente no vértice selecionado. A convergência usa a inicialização de fonte e o mesmo envio seletivo de deltas do GraphX. Os ranks personalizados normalizam para massa1, enquanto o PageRank comum continua normalizando para o número de vértices. As arestas retornadas têm peso1/outDegree e o tipo do resultado é Graph<f64,f64>.

A lógica executa em Rust e compartilha o núcleo de pesos/mensagens com o PageRank comum. Não há chamada de produção à JVM.

## Resultado confirmado

O script `tests/reference/PersonalizedPageRankReference.scala` executou as APIs reais do Spark4.3.0 em local[2] dentro do Docker. O corpus contém53 casos:28 de iterações fixas e25 de convergência. Foram comparados ranks e pesos em ciclos, grafo assimétrico, cadeia, arestas paralelas, fonte isolada, fonte ausente, grafo vazio e ID negativo, incluindo reset0/1 e tolerância positiva infinita.

Todos coincidiram com tolerância1e-10×max(1,|esperado|), comparando NaN/infinito separadamente. Uma fonte isolada recebe rank1 e os demais recebem0. Uma fonte ausente produz NaN, como o GraphX; o motor não substitui esse resultado por um erro ou distribuição inventada.

O Oracle não executou convergência personalizada sem limite em ciclos com reset0: os deltas podem não decair, mantendo o Spark em execução indefinidamente. O comportamento com limite finito do Rust foi testado separadamente e não foi contado como convergência equivalente do Spark.

Três testes novos passaram. A suíte inteira de engine-graph passou **33 testes, zero falhas/ignorados**, incluindo os55 casos de PageRank comum, os particionadores e diff/cache. Os53 casos de dados não representam53 testes independentes. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

Arquivos de teste, script e fixture são permanentes em engine-graph/tests. Logs e resumo ficam em `target/project_audit/2026-12-21-graph-personalized-pagerank/`.

## Gaps que continuam

Atualização da entrega76: a variante paralelo-personalizada com múltiplas fontes foi implementada e comparada em 135 casos; ver [relatório de múltiplas fontes](graph-parallel-personalized-pagerank-2026-12-21.md). O scheduler/shuffle/mensagens entre executores e recuperação distribuída continuam pendentes. O modo convergente mantém o limite local explícito de até10mil rodadas; um limite escolhido abaixo do necessário pode retornar resultado parcial. Reduções em grafos grandes e igualdade universal bit a bit não foram certificadas.

O trabalho usou target de compilação isolado e manteve o target total abaixo de150GB. Arquivos SQL/Connect/janelas/variant reservados ao Claude não foram alterados nem incluídos no commit desta tarefa. Dependências reais do plugin JVM permanecem para o final; a JVM foi usada aqui somente como referência de teste.
