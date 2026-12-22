# ShortestPaths: direção e contagem de saltos — 2026-12-21

`Graph::shortest_paths` tinha um contrato diferente do GraphX: calculava distâncias ponderadas **a partir** dos landmarks. A função livre `engine_graph::shortest_paths` já calculava corretamente saltos dirigidos **até** os landmarks. O método público agora usa esse mesmo núcleo de busca em largura reversa.

Na cadeia `1 → 2 → 3 → 4`, com pesos `9,5 / -2 / 100` e landmark `1`, o método anterior retornava distâncias `0 / 9,5 / 7,5 / 107,5`. O GraphX retorna somente a distância `1 → 1 = 0`; os mapas dos demais vértices ficam vazios. Para landmark `4`, os resultados corretos são `3 / 2 / 1 / 0` saltos, independentemente dos pesos.

## Comportamento e migração

O método retorna `Graph<BTreeMap<VertexId, i32>, E>`, aceita atributos de aresta arbitrários com `E: Clone` e conserva as arestas originais. Atributos dos vértices não precisam implementar `Clone`. Landmarks ausentes são ignorados, duplicados são deduplicados e cada mapa contém somente landmarks alcançáveis. Vértices isolados e grafos vazios seguem o mesmo contrato.

Consumidores que precisavam das distâncias ponderadas `f64` anteriores devem chamar `weighted_shortest_paths_from_landmarks`. Esse método preserva a implementação anterior como extensão local explícita, assumindo pesos não negativos; não corresponde ao `GraphX ShortestPaths.run`. O teste ponderado existente passou a chamar esse nome. Não foram encontrados outros consumidores Rust do método antigo no projeto.

## Evidência e testes

O script permanente `crates/engine-graph/tests/reference/ShortestPathsReference.scala` chama `ShortestPaths.run` no Spark 4.3.0 real, em Docker com `local[2]`. São **35 casos**: 7 grafos × 5 seleções de landmarks. Incluem cadeia, grafo assimétrico com ciclo, self-loop e arestas paralelas, IDs extremos de 64 bits, vértices isolados, singleton e vazio; landmarks vazios, únicos, múltiplos, repetidos e ausentes. Pesos negativos, zero, NaN e infinitos verificam que o algoritmo ignora os atributos das arestas.

O teste antes da correção confirmou falha no método e aprovação da função livre. Depois da correção, ambas as APIs coincidiram nos 35 mapas de distâncias inteiras, e o método preservou endpoints e atributos das arestas, incluindo os casos IEEE. A ordem original das arestas é preservada no Rust; a comparação com o Spark usa o multiconjunto de arestas, sem exigir ordem de coleta. Um terceiro teste verifica arestas com payload de texto, vértices sem `Clone` e retorno de distâncias `i32`.

A suíte inteira de `engine-graph` passou **39 testes, zero falhas e zero ignorados**, incluindo os 36 anteriores. Os 35 casos de dados não são contados como testes independentes. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

Fixture e testes estão na crate. Logs do baseline, referência Docker, teste final e resumo ficam em `target/project_audit/2026-12-21-graph-shortest-paths/`. O target total terminou a validação em aproximadamente **147,4 GB**, abaixo da cota decimal de 150 GB. O container próprio terminou e foi removido.

## Limites

O núcleo executa uma BFS reversa por landmark único presente, localmente, em `O(L × (V + E))`. Não implementa Pregel distribuído, scheduler, shuffle, mensagens entre executores ou recuperação de workers. Compatibilidade universal de erros e comportamento de execução distribuída não foi certificada.

A produção executa em Rust. A JVM foi usada somente como oráculo de teste; dependências reais do plugin continuam para o final. Os arquivos ORC/SQL, manifests e vendor reservados ao Claude foram preservados.


## Reteste em 2026-12-22

A suíte completa `engine-graph` passou novamente, agora com 104 testes, zero falhas e zero ignorados; os 35 casos de ShortestPaths estão incluídos. O inventário foi corrigido para registrar o comportamento atual de saltos inteiros até landmarks e a extensão ponderada com nome separado. A implementação de produção não precisou de nova alteração.
