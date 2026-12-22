# ConnectedComponents GraphX — 2026-12-21

A linha do CSV marcava rótulos e limite de iterações como não auditados. A referência executou `org.apache.spark.graphx.lib.ConnectedComponents.run` no Spark 4.3.0 real, em Docker/local[2], e comparou os rótulos e arestas com `Graph::connected_components` em Rust.

Os **21 casos passaram**: 7 grafos com `maxIterations` 1, 2 e 10. A referência cobriu uma cadeia de arestas dirigidas em um só sentido e em sentido reverso, um grafo assimétrico com componente fraca, componentes separados, IDs negativos e `Long.MinValue`/`Long.MaxValue`, vértices isolados, self-loops, arestas paralelas e grafo vazio. Os rótulos são o menor `VertexId` de cada componente fraca. Limites baixos retornam propagação parcial, igual ao GraphX. A orientação, o payload e a ordem das arestas de entrada permanecem na saída.

Ambos os motores rejeitam limite zero. O Rust usa `GraphError::InvalidIterationCount`; o Spark lança `java.lang.IllegalArgumentException`. A condição de rejeição coincide, mas não a classe de erro.

A suíte completa de `engine-graph` passou **42 testes, zero falhas e zero ignorados**, incluindo 2 testes novos; os 21 casos de referência não são contados como testes individuais. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

O script Scala, fixture e testes estão em `crates/engine-graph/tests`. Logs e resumo ficam em `target/project_audit/2026-12-21-graph-connected-components/`. O target compartilhado mediu 150.55 GB durante o fechamento, acima da cota de 150 GB; havia compilações de outros binários ativas, então não removi artefatos compartilhados. A limpeza segura fica para depois que os compiladores terminarem.

A implementação executa localmente em Rust. A comparação não certifica scheduler GraphX distribuído, Pregel/RDD entre executores, shuffle, mensagens, recuperação, escala ou paridade universal de erros. O Spark foi usado somente como oráculo.


## Reteste em 2026-12-22

A suíte completa `engine-graph` passou novamente com 104 testes, zero falhas e zero ignorados; os 21 casos de ConnectedComponents continuam cobertos. O inventário foi alinhado ao relatório e preserva o gap real da classe de erro. Não houve alteração de produção.
