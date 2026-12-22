# VertexRDD.minus — 2026-12-22

`VertexRDD::minus` agora retorna os vértices do lado esquerdo cujos IDs não aparecem no `VertexRDD` de entrada. Os atributos preservados são sempre os do lado esquerdo. `minus_ids` fornece a mesma operação para uma coleção local de IDs e cobre o overload Spark que recebe um RDD de pares.

## Validação com Spark 4.3.0

O oráculo comparou seis casos: overloads com RDD simples e `VertexRDD`, IDs duplicados/extras na entrada direita, IDs `Long.MinValue`/`Long.MaxValue`, ausência de sobreposição, entrada esquerda vazia e entradas direitas vazias. Em todos os casos, os IDs e valores de saída coincidiram. Spark preservou o particionador do lado esquerdo com três partições; o resultado local conserva a contagem declarada de partições e acrescenta `minus` à lineage.

Os dois testes focados passaram, incluindo laziness e recomputação: o resultado não materializa ao ser construído, reutiliza a cache do pai e recalcula após `unpersist`. A suíte completa `engine-graph` passou **86/86**, sem falhas ou ignorados; `cargo fmt -p engine-graph -- --check`, `git diff --check` e a integridade dos CSVs também passaram. O overload `minus_ids` recebe uma coleção local já disponível em memória; ele não executa um RDD distribuído nem reproduz shuffle.

## Limites

O `VertexRDD` local não representa índice/shipping tables GraphX nem partições remotas. A comparação cobre semântica de conjunto/valores e metadata local de partição, sem afirmar paridade de scheduling, rede, recovery ou custo de execução distribuída.

Fonte: [VertexRDD.scala do Spark 4.3.0](https://raw.githubusercontent.com/apache/spark/v4.3.0/graphx/src/main/scala/org/apache/spark/graphx/VertexRDD.scala).
