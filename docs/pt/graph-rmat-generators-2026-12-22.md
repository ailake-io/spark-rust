# R-MAT GraphX — 2026-12-22

A auditoria comparou `GraphGenerators.rmatGraph` do Spark 4.3.0 real, executado em Docker com `local[2]`, com o gerador nativo em `engine-graph`.

## Diferenças corrigidas

O teste de baseline falhou: para uma entrada sem arestas (`requestedNumVertices=1`, `numEdges=0`), Rust publicava um vértice isolado com grau zero; o Spark devolvia grafo vazio. A comparação dos resultados do Spark também confirmou que o R-MAT começa no quadrante inferior direito da matriz adjacente, de IDs `[N/2, N)`, e o código Rust estava sorteando sobre o quadrado inteiro. O GraphX cria vértices para endpoints presentes nas arestas e usa grau de saída como atributo, incluindo destinos com grau zero, sem preservar vértices padded isolados.

Rust agora segue esse quadrante, mantém arestas dirigidas sem duplicatas e cria somente a união de endpoints, com grau de saída como atributo. O parâmetro seed continua disponível na API Rust como extensão determinística local.

## Evidência e testes

Foram observadas 8 saídas Spark, com parâmetros `(requested vertices, edges)` de `(1,0)`, `(2,0)`, `(2,1)`, `(3,0)`, `(3,4)`, `(5,1)`, `(5,8)` e `(8,8)`. A suíte diferencial verifica a contagem exata de arestas, IDs limitados ao quadrante `[N/2,N)`, unicidade de pares, atributo de aresta `1`, conjunto de vértices igual à união dos endpoints e grau de saída de cada vértice. Os mesmos invariantes são aplicados a uma execução Rust seeded. O fixture contém uma observação concreta do Spark, mas o teste não compara o conjunto sorteado com o conjunto Rust.

`rmatGraph` no Spark 4.3 não aceita seed e escolhe quadrantes com novos `java.util.Random`; por isso, igualdade universal dos tuples aleatórios não é verificável nem prometida por esta API. A referência oficial descreve o ponto inicial em `N/2` e a criação de vértices por `outDegreeFromEdges`: [GraphGenerators.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/util/GraphGenerators.scala).

O teste focal passou 1/1. A suíte completa de `engine-graph` passou **47 testes, zero falhas e zero ignorados**; `cargo fmt -p engine-graph -- --check` também passou. Comando da suíte: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`. O teste de baseline anterior à correção falhou conforme esperado e está registrado em `target/project_audit/2026-12-22-graph-rmat/baseline-tests.log`.

## Gaps restantes

`log_normal_graph` ainda não foi diferencialmente validado para o RNG Java, seed stream, distribuição por partições e limites de amostra. `random_graph` permanece helper local sem método GraphX com esse nome. Os limites de tamanho e o limite de tentativas do R-MAT Rust protegem a execução local e podem rejeitar cargas que um Spark distribuído tentaria executar.

O script Spark, fixture e teste ficam em `crates/engine-graph/tests`; logs e resumo ficam em `target/project_audit/2026-12-22-graph-rmat/`. O target compartilhado segue acima de 150 GB e o Spark Connect do Claude continua ativo; nenhum artefato compartilhado foi removido.
