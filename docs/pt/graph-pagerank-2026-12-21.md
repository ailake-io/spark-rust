# PageRank no motor Rust e referência GraphX — 2026-12-21

O PageRank de iterações fixas não aplicava a normalização final do GraphX e retornava os atributos originais das arestas. O modo de convergência usava uma atualização síncrona de todo o grafo com critério global de delta, sem o envio seletivo de mensagens do Spark.

A implementação Rust agora normaliza os ranks para somar o número de vértices e produz arestas com peso1/outDegree. O modo de convergência mantém rank/delta por vértice, envia mensagens somente quando o delta da fonte é estritamente maior que a tolerância e ativa para a próxima rodada somente os vértices que receberam mensagens. Nenhum desses cálculos chama JVM.

## Resultado observável e mudança de API

Para a cadeia1→2→3 com uma iteração e reset0,15, o código anterior retornava ranks0,15/1/1. O GraphX e o Rust corrigido retornam aproximadamente0,2093023/1,3953488/1,3953488, cuja soma é3.

Os métodos `page_rank` e `page_rank_until_convergence` agora retornam **Graph<f64,f64>**: ranks nos vértices e pesos nas arestas, como o GraphX. O segundo parâmetro de tipo deixa de ser o atributo de aresta da entrada. Consumidores Rust que declaravam explicitamente Graph<f64,E> precisam ajustar o tipo e conservar o grafo original quando precisarem dos atributos anteriores.

Os resultados IEEE de limites não são convertidos para números convenientes. Por exemplo, a referência produz NaN quando a soma final dos ranks é zero, e na convergência com reset1. A implementação preserva esses resultados. Tolerância positiva infinita, aceita pelo Spark, também é aceita; valores negativos/NaN e probabilidades inválidas são rejeitados.

## Testes

O script `tests/reference/PageRankReference.scala` executou PageRank.run e runUntilConvergence no GraphX real do Spark4.3.0, local[2], em Docker. O fixture inclui55 combinações de grafo/parâmetros: par mútuo, cadeia, sumidouros/isolados, arestas paralelas, self-loop, grafo vazio e ciclo assimétrico, com diferentes iterações/tolerâncias e reset0/0,15/1.

Os55 casos coincidiram para ranks e pesos, com tolerância1e-10×max(1,|esperado|). NaN e infinito são comparados separadamente. Isso verifica equivalência numérica no corpus, não igualdade universal bit a bit de reduções paralelas.

Passaram3 testes de PageRank e os27 demais da crate: **30 testes, zero falhas/ignorados**. Os55 casos de dados não são somados como testes independentes. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`; validação final focal repetida após tornar exata a contagem dos casos. Evidências em `target/project_audit/2026-12-21-graph-pagerank/`.

## Gaps restantes

Atualização da entrega75: PageRank personalizado de uma fonte foi implementado e comparado em53 casos adicionais, com massa total1; ver graph-personalized-pagerank-2026-12-21.md. Atualização da entrega76: paralelo-personalizado também implementado, com 135 casos comparados; ver [relatório de múltiplas fontes](graph-parallel-personalized-pagerank-2026-12-21.md). Continuam pendentes implementação distribuída de scheduling/shuffle/mensagens e recuperação de workers. O modo convergente preserva um limite explícito local de no máximo10mil rodadas; ao atingir um limite menor escolhido pelo chamador pode retornar resultado parcial, diferente de uma execução sem esse limite. Não há certificação universal de erro/tipo JVM nem precisão bit a bit para toda ordem de redução.

Esta entrega modifica somente engine-graph, testes, CSV e docs correspondentes. SQL/Connect e os arquivos de coerção/overflow permanecem sob a frente do Claude. O target de testes é isolado e o target total continua abaixo da cota de150GB.
