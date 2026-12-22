# logNormalGraph GraphX — 2026-12-22

A comparação executou `GraphGenerators.logNormalGraph` do Spark 4.3.0 real em Docker (`local[2]`) e verificou a topologia completa e atributos contra `engine-graph`.

## Paridade seeded

O fixture contém 11 resultados, inclusive contagens de vértices -1 e 0, um vértice, sigma zero, sigma negativo, seeds negativos e positivos, amostras que podem ultrapassar o limite e dois números de partições (1 e 3) com os mesmos parâmetros. Para os seeds explícitos, todos coincidiram exatamente: IDs e atributos de todos os vértices, ordem lógica de origem/destino, multiplicidade de arestas paralelas e atributo `1`. O resultado foi igual com uma e três partições.

O baseline falhava logo na contagem zero: Rust rejeitava `num_vertices=0`, mas Spark devolvia grafo vazio; GraphX também devolve vazio para contagem negativa. A implementação agora aceita contagens assinadas sem quebrar chamadas positivas com `usize`, aceita seeds signed ao mesmo tempo que continua aceitando `u64`, e replica o fluxo seeded de `java.util.Random`, incluindo `nextGaussian`, reamostragem quando `exp(mu + sigma * Z) >= numVertices`, `nextInt(bound)` e seeds derivados por origem. Sigma negativo é aceito como no Spark.

Quando `seed=-1`, GraphX escolhe uma semente nova por execução. Rust também abre um stream novo para esse sentinela; o teste confirma que duas chamadas produzem grafos diferentes. Como a execução é intencionalmente não semeada, não há igualdade garantível dos tuples entre Spark e Rust nesse modo.

## Testes

O diferencial passou **2/2 testes focais** e a suíte completa de `engine-graph` passou **49 testes, zero falhas e zero ignorados**. `cargo fmt -p engine-graph -- --check` passou. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

A referência oficial é [GraphGenerators.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/util/GraphGenerators.scala). O script, fixture e teste estão em `crates/engine-graph/tests`; outputs e logs ficam em `target/project_audit/2026-12-22-graph-lognormal/`.

## Limites restantes

O motor Rust segue local e aplica limites próprios de 1.000.000 vértices, 2.000.000 arestas e 10.000 tentativas de amostragem por vértice; rejeita parâmetros não finitos. Spark pode tentar cargas maiores e não tem esses limites locais. O sentinela `-1` fornece comportamento aleatório, mas não uma sequência idêntica entre runtimes. No fechamento, `target` mediu aproximadamente **139.99 GB**; o servidor Spark Connect do Claude permanecia ativo, então nenhum artefato compartilhado foi removido.
