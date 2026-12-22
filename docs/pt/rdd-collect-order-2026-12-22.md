# RDD.collect e fatiamento de parallelize — 2026-12-22

## Diferença encontrada

`Rdd::collect` já concatenava partições em ordem, mas `Rdd::parallelize` distribuía o resto nas primeiras partições. O Spark usa limites `floor(i * N / P)`. Assim, uma entrada de um valor em quatro partições fica na última partição; três valores em cinco partições ficam em `[[], [1], [], [2], [3]]`. A divergência afetava `mapPartitionsWithIndex`, `coalesce`, `zipWithIndex` e `zipWithUniqueId`, embora o vetor simples retornado por `collect` ainda parecesse igual.

## Correção

`Rdd::parallelize` agora calcula os intervalos contíguos com a fórmula do Spark. `collect` mantém a ordem de partição e a ordem local dos valores. Os testes esperados de `coalesce`, `zipWithIndex` e `zipWithUniqueId` foram ajustados à divisão observada.

## Verificação Spark 4.3.0

O oráculo Docker `apache/spark:4.3.0`/Scala 2.13.18 comparou quatro casos: oito valores em quatro partições, um valor em quatro, três valores em cinco e entrada vazia com três partições. Também mapeou cada partição a um marcador antes de `collect`; os valores chegaram na ordem das partições, com as vazias preservadas no mapeamento.

Teste focal **1/1**. Suíte `engine-rdd` **59/59 testes em 17 grupos**, sem falhas ou ignorados. `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram. Referência e logs estão em `crates/engine-rdd/tests/reference/RddCollectReference.scala` e `target/project_audit/2026-12-22-rdd-collect/`.

O executor continua local; a coleta não reproduz scheduling distribuído, retry/speculation ou transferência entre workers.
