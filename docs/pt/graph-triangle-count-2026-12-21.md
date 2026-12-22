# TriangleCount GraphX — 2026-12-21

A linha do CSV marcava a comparação diferencial de `TriangleCount` como pendente. A auditoria chamou `org.apache.spark.graphx.lib.TriangleCount.run` no Spark 4.3.0 real em Docker, com `local[2]`, e comparou com o `Graph::triangle_count` Rust já existente.

Os 11 casos passaram: triângulos com arestas para frente, reversas, em ambas direções e em um único sentido; quadrado com diagonal; arestas paralelas e orientações repetidas; self-loops; componentes desconexos; vértices sem arestas; e grafo vazio. As contagens de cada vértice coincidiram. A saída também conservou os endpoints orientados e atributos originais de cada aresta.

O teste confirma que o GraphX remove self-loops para a contagem e usa vizinhos distintos, portanto arestas paralelas não multiplicam votos. A saída mantém as arestas originais. A implementação local existente já fazia isso e passou no corpus, então não foi necessária alteração de produção.

A suíte completa `engine-graph` passou **40 testes, zero falhas e zero ignorados**, incluindo o teste diferencial novo. Os 11 grafos da fixture não são contados como 11 testes separados. Comando: `cargo test -p engine-graph --offline --locked --target-dir target/graph-parity71 -j 2`.

O oráculo, fixture e teste estão em `crates/engine-graph/tests`; logs e resumo ficam em `target/project_audit/2026-12-21-graph-triangle-count/`. Após o teste, `du -sb target` mediu **149,54 GB**. Durante o fechamento, o target compartilhado voltou a crescer; a última medida foi **150.28 GB**, acima da cota de 150 GB, enquanto havia compilação Rust ativa do Claude. A limpeza dos artefatos compartilhados fica para depois que os compiladores terminarem. O container próprio terminou e foi removido.

A verificação não prova equivalência universal nem desempenho em grafos grandes. Execução GraphX distribuída, scheduler, shuffle, mensagens entre executores e recuperação continuam pendentes. Em produção o cálculo continua em Rust; a JVM foi usada somente como oráculo. Os arquivos ORC/SQL do Claude foram preservados.


## Reteste em 2026-12-22

A suíte completa `engine-graph` voltou a passar, agora com 104 testes, zero falhas e zero ignorados. O teste diferencial de 11 grafos segue incluído. O CSV principal e o inventário foram corrigidos: o resumo da linha ainda marcava a comparação como pendente apesar do relatório e fixture já existentes. Nenhuma mudança de produção foi necessária.
