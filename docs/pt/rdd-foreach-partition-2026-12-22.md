# RDD.foreachPartition — 2026-12-22

## Verificação Spark 4.3.0

O PySpark 4.3.0 em `local[2]` executou `foreachPartition` para três valores em sete partições. O callback foi chamado sete vezes: as partições 0, 1, 3 e 5 estavam vazias; as outras continham, respectivamente, `[4]`, `[1]` e `[4]`. Antes da primeira ação não houve callback nem avaliação upstream. Depois da primeira, havia sete callbacks e três valores processados; repetir a ação elevou esses números para 14 e seis. Um RDD vazio com cinco partições chamou o callback cinco vezes com iteradores vazios.

Rust coincidiu nos IDs, conteúdo e número de partições, partições vazias e reexecução da lineage entre ações. A assinatura Rust passa `(partition_index, Vec<T>)`, materializando os valores por partição e expondo diretamente o índice. PySpark passa um iterador; a closure pode obter o índice via `TaskContext`. Uma `RuntimeError` na closure Python abortou a tarefa e chegou como `Py4JJavaError`. Panic na closure Rust desenrola; apenas erros de avaliação do RDD retornam `RddError`.

Não houve mudança de produção: o comportamento local testado já coincidia nos valores e chamadas observáveis.

## Validação

- Fixture PySpark: `crates/engine-rdd/tests/reference/RddForeachPartitionReference.py`; resultados em `target/project_audit/2026-12-22-rdd-foreach-partition/spark-reference.log`.
- Testes focais: **3/3**, incluindo IDs/valores por partição, vazios, repetição e panic da closure.
- Suíte `engine-rdd`: **89/89 testes em 32 grupos**, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-foreach-partition/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- `target` permaneceu em **129 GB**, abaixo do teto de 150 GB.

## Limites

O oracle é local e não certifica retries, speculation ou efeitos exactly-once distribuídos. O executor Rust continua local e sequencial; a closure Python trabalha com iteradores e tarefas Spark.
