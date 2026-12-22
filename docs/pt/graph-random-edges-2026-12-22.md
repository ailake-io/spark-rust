# GraphGenerators.generateRandomEdges — 2026-12-22

Foi acrescentada `engine_graph::generators::generate_random_edges`, equivalente local ao helper público `GraphGenerators.generateRandomEdges(src, numEdges, maxVertexId, seed)` do Spark 4.3.0.

## Semântica medida

Para seed explícita diferente de `-1`, a função usa a mesma sequência de `java.util.Random.nextInt(maxVertexId)` do Spark. Cada aresta conserva o `src`, recebe atributo `1`, usa destino no intervalo `[0, maxVertexId)` e não elimina paralelas. A origem pode ser qualquer `i32`, inclusive `i32::MIN`. Contagem zero ou negativa retorna vetor vazio antes de validar o limite, como `Array.fill` no Scala. Com contagem positiva, `maxVertexId <= 0` falha com a mensagem `bound must be positive`. Seed `-1` escolhe um fluxo local novo, como o sentinel padrão do Spark; os tuples não são determinísticos nesse caso.

O port local limita a saída a `MAX_GENERATED_EDGES` (2.000.000) e retorna `InvalidGeneratorSize` acima desse teto para proteger memória local. O teto não existe como regra equivalente em `generateRandomEdges` do Spark.

## Validação

O oráculo `RandomEdgesGeneratorReference.scala` foi executado em Spark 4.3.0 real no Docker, `local[2]`. Foram registrados três fluxos seeded com sequência exata, origem extrema, seed negativa, destinos repetidos, contagem zero/negativa e limites de destino zero/negativo. Os quatro testes focados passaram, a suíte completa `engine-graph` passou **81/81**, sem falhas ou ignorados, e `cargo fmt -p engine-graph -- --check`, `git diff --check` e a estrutura dos dois CSVs passaram. A fixture e o teste Rust estão em `crates/engine-graph/tests`; os logs e JSON do Spark estão em `target/project_audit/2026-12-22-graph-random-edges/`.

## Escopo que continua diferente

O helper é local e serial. Não implementa RDDs distribuídos, particionamento, execução em cluster ou integração com outros métodos GraphX. Seed `-1` não promete tuples iguais entre processos, e o limite local de 2 milhões de arestas é uma restrição deliberada do runtime Rust.

Fonte: [GraphGenerators.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/util/GraphGenerators.scala).
