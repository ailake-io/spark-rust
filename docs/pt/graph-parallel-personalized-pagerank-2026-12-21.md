# PageRank personalizado de múltiplas fontes em Rust — 2026-12-21

O motor `engine-graph` ganhou `page_rank_parallel_personalized(iterations, reset_probability, sources)`, correspondente ao `GraphX PageRank.runParallelPersonalizedPageRank`. O retorno é `Graph<Vec<f64>, f64>`: cada vértice tem uma coordenada por fonte, na ordem solicitada, e as arestas carregam pesos `1/outDegree`. A execução faz a propagação conjunta dos vetores em Rust, sem chamar a JVM em produção.

Cada coluna normaliza separadamente para massa 1. Fontes ausentes e colunas sem massa produzem `NaN`. Fontes repetidas seguem `sources.zipWithIndex.toMap` da referência: a última posição do ID é usada; posições anteriores ficam sem massa. Por exemplo, `[1, 2, 1]` mantém o rank da fonte 1 na terceira coluna, com `NaN` na primeira. A lista vazia é rejeitada. Vértices de saída usam vetores densos Rust; não há promessa de representação binária igual a `ml.linalg.SparseVector`.

## Divergência encontrada e regra de compatibilidade

Propagar vetores matematicamente e normalizar as colunas não reproduziu o Spark após várias rodadas. O rastreamento do GraphX confirmou uma diferença entre ranks dos vértices e ranks nas réplicas usadas pelas arestas. O bytecode de `Breeze 2.1 SparseArray.equals` compara entradas ativas até um dos iteradores terminar, sem verificar o restante. Assim, um vetor esparso vazio pode ser considerado igual a um vetor preenchido. A atualização de réplicas através de `VertexRDD.diff` pode omitir essa mudança.

O Rust mantém ranks dos vértices e réplicas separadamente, conserva os zeros explícitos e aplica essa regra somente dentro desta API de PageRank. A igualdade geral dos vetores e o `VertexRDD.diff` genérico permanecem com seus contratos usuais. Essa peculiaridade explica por que o resultado paralelo pode diferir de executar o PageRank personalizado escalar para cada fonte.

A diferença também foi reproduzida com 1, 2 e 3 partições e 1 a 4 rodadas no Spark. Operações Breeze isoladas de soma, multiplicação e igualdade foram verificadas; o rastreamento registra as mensagens e réplicas por rodada. As primeiras versões locais falharam na comparação e foram ajustadas antes da entrega.

## Validação

A referência permanente é `crates/engine-graph/tests/reference/ParallelPageRankReference.scala`, que chama a API real do Spark 4.3.0 em Docker com `local[2]`. O corpus contempla IDs negativos, grafo assimétrico, fontes ausentes/repetidas/isoladas, cadeia, arestas paralelas, self-loop e grafo vazio, com reset 0, 0,15 e 1 e múltiplos números de rodadas.

**Os 135 casos coincidiram em ranks e pesos.** Foram usados 9 grafos, 5 contagens de rodadas (1, 2, 3, 4 e 7) e 3 probabilidades de reset. Os quatro parâmetros inválidos medidos na referência foram rejeitados; não se alega equivalência da classe de erro Rust/JVM. A suíte inteira passou **36 testes, zero falhas e zero ignorados**, incluindo 3 testes novos e as 33 regressões anteriores. A tolerância numérica é `1e-10 × max(1, |esperado|)`; `NaN` e infinitos são comparados explicitamente. Casos de dados não são contados como testes independentes.

Comando da suíte: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`. Fixtures e testes permanecem na crate; logs, probes, bytecode de referência e resumo ficam em `target/project_audit/2026-12-21-graph-parallel-pagerank/`.

## Limites restantes

A computação e as réplicas são locais, com memória proporcional ao grafo e às coordenadas ativas; o retorno denso ocupa espaço proporcional a vértices × fontes. Não foi implementado scheduler/shuffle/serviço de mensagens entre executores nem recuperação distribuída. Igualdade universal bit a bit e compatibilidade de classes de erro JVM não foram certificadas. Os métodos convergentes escalares conservam o limite explícito local de até 10 mil rodadas.

Dependências reais do plugin JVM continuam para o final. A JVM desta entrega foi usada como oráculo de teste. Arquivos SQL/Connect/funções/janelas/variant reservados ao Claude foram preservados.

O target total terminou esta validação em aproximadamente 141 GB, abaixo da cota decimal de 150 GB. Os containers próprios terminaram e foram removidos; nenhum processo alheio foi interrompido.
