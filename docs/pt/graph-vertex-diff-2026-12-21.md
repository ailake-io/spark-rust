# VertexRDD.diff e cache de linhagem no motor Rust — 2026-12-21

`VertexRDD.diff` tinha um contrato diferente do Apache Spark4.3.0: produzia pares de valores opcionais e incluía vértices inseridos/removidos. O GraphX retorna um VertexRDD com somente as chaves presentes nos dois lados cujo valor mudou, usando o valor do outro RDD.

A implementação Rust agora aplica esse contrato de forma preguiçosa e preserva o particionador da esquerda. O comparador diagnóstico anterior continua disponível como `diff_entries`; `diff_with`, que aceita tipos diferentes e uma igualdade customizada, permanece uma extensão local, sem se declarar API equivalente do Spark.

## Mudança de API Rust

- `before.diff(&after)` agora retorna `VertexRDD<V>`; use `.collect()` para obter os pares `(id, valor_novo)`.
- Para o antigo vetor `(id, (Option<valor_antigo>, Option<valor_novo>))`, use `before.diff_entries(&after)`.
- O valor precisa ser Clone+PartialEq e ter lifetime estático para a linhagem preguiçosa.

Exemplo da referência: esquerda `{1:10,2:20,3:30}`, direita `{1:10,2:99,4:40}`. O resultado de esquerda.diff(direita) é somente `{2:99}`; no sentido inverso é `{2:20}`. Nem a remoção de3 nem a inclusão de4 fazem parte de diff.

## Cache dos pais

A correção da execução preguiçosa expôs outra diferença: os handles de pais eram clonados com memos independentes, portanto uma transformação podia reexecutar um pai já cacheado. Agora os clones de um mesmo RDD lógico compartilham o memo e o estado persist/unpersist. Cada transformação filha continua tendo seu próprio memo. Remover o cache de um pai não remove um cache já materializado na filha.

## Verificação

O script `tests/reference/VertexDiffReference.scala` executou GraphX real no Spark4.3.0 local[2] em Docker. O fixture JSON registra cinco casos (forward, reverse, igual, esquerda vazia, direita vazia), particionadores2/3→2 e o ciclo de cache dos pais.

Contagens de avaliação da referência e do Rust: **[0,3,3,3,6]** — antes de ação, após materializar o cache, após construir diff, após ler diff com cache e após unpersist/releitura. Os resultados continuaram `{2:99}` após a recomputação.

Três testes novos conferem resultados, laziness/particionador/cache e compartilhamento de memo entre handles com independência do cache das filhas. O comparador diagnóstico manteve seu teste existente com o nome atualizado. Toda a crate passou: **27 testes, zero falhas/ignorados**, incluindo as regressões de atribuição de arestas e vértices.

Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`. Logs e `final-summary.json` em `target/project_audit/2026-12-21-graph-vertex-diff/`. O REPL em container read-only registrou avisos de biblioteca nativa/histórico; o cálculo e a gravação do JSON da referência terminaram e foram verificados.

## Limites

Este corpus compara valores inteiros e estado/cache locais. Igualdade universal para todos os tipos de valor, serialização de RDDs, scheduler/shuffle, mensagens entre executores e recuperação distribuída continuam pendentes. Nenhuma implementação desta entrega chama JVM; ela foi usada somente como referência de teste. Arquivos SQL/Connect/overflow do Claude permaneceram fora desta tarefa.
