# LabelPropagation GraphX — 2026-12-22

A auditoria comparou `Graph::label_propagation` com `org.apache.spark.graphx.lib.LabelPropagation.run` no Spark 4.3.0 real, dentro do Docker em `local[2]`.

## Casos medidos

A fixture contém **45 resultados**: 9 grafos com `maxSteps` 1, 2, 3, 5 e 10. Os grafos cobrem um par, estrela, caminho, ciclo dirigido, arestas paralelas e self-loop, componentes desconexos, vértices sem arestas, grafo vazio e grafo completo pequeno. Rótulos e arestas de saída coincidiram em todos esses casos. A referência também confirmou que zero passos é recusado; Spark lança `IllegalArgumentException`, e Rust retorna `GraphError::InvalidIterationCount`.

Os 45 casos não bastam para garantir o desempate de votos. O algoritmo do GraphX usa `Map.maxBy` na contagem, e a ordem de iteração do mapa não define qual rótulo vence quando as contagens empatam. Um probe separado executou 30 combinações com vizinhos em ordens diferentes e 1, 2 ou 3 partições. Para a estrela cujos vizinhos têm IDs `101`, `1001` e `10001`, o GraphX escolheu `10001`; a implementação Rust escolhe `101`, o menor ID. Em outro conjunto, o resultado do Spark também mudou com partição e ordem.

Não há uma escolha global, estável e compatível com Spark que se possa inferir para empates. Rust mantém a escolha determinística pelo menor ID como extensão local. Portanto, a paridade exata dos resultados com votos empatados continua sendo um gap confirmado. Quando existe um líder único, essa regra de desempate não interfere no resultado.

## Testes e limites

A suíte completa de `engine-graph` passou **45 testes, zero falhas e zero ignorados**, incluindo 3 testes de LabelPropagation. Um teste cobre os 45 resultados medidos e os payloads das arestas; os casos de dados não são contados como testes separados. Um teste registra explicitamente a regra de desempate local. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

Scripts, fixture e testes estão em `crates/engine-graph/tests`. Logs, as 30 medições de desempate e resumo ficam em `target/project_audit/2026-12-22-graph-label-propagation/`. O target compartilhado mediu 150.57 GB, acima da cota de 150 GB; a limpeza permanece para depois de todos os testes e compilações do projeto.

A execução em Rust é local. Pregel/RDD distribuído, scheduler, shuffle, mensagens entre executores e recuperação continuam pendentes. A JVM foi usada apenas como oráculo. Nenhuma alteração de produção foi necessária para esta auditoria.


## Reteste em 2026-12-22

A suíte completa `engine-graph` passou novamente com 104 testes, zero falhas e zero ignorados. Os testes de 45 resultados e empate local seguem incluídos. O inventário foi atualizado para mostrar tanto a cobertura existente quanto a divergência real de desempate; não houve alteração de produção.
