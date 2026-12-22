# RDD.foreach — 2026-12-22

## Verificação Spark 4.3.0

O PySpark 4.3.0 em `local[2]` avaliou três valores `[4, 1, 4]` em sete partições. Antes de chamar `foreach`, o acumulador upstream e o acumulador de visitas estavam em zero. A primeira ação visitou os três valores uma vez e somou nove; a segunda reexecutou a lineage, elevando os acumuladores para seis visitas e soma 18. Um RDD vazio com cinco partições manteve cinco partições e executou zero callbacks.

O Rust local coincidiu nos valores visitados, duplicatas, callback por valor, partições vazias e reexecução da lineage entre ações sem cache. O `foreach` de Spark executa tarefas paralelas; não há ordem global garantida para efeitos colaterais entre partições. O loop local percorre partições e valores sequencialmente.

Uma closure Python que lança `RuntimeError` faz a tarefa falhar e a chamada retorna `Py4JJavaError` no driver. A closure Rust tem tipo `Fn(T)`, sem retorno de erro: um panic desenrola o processo; somente erros vindos do cálculo do RDD são devolvidos como `RddError`. Esse limite de superfície/execução não foi alterado nesta entrega.

## Validação

- Fixture PySpark: `crates/engine-rdd/tests/reference/RddForeachReference.py`; resultados em `target/project_audit/2026-12-22-rdd-foreach/spark-reference.log`.
- Testes focais: **3/3**, incluindo linha lazy, duplicatas, ação repetida, entrada vazia e panic da closure.
- Suíte `engine-rdd`: **86/86 testes em 31 grupos**, sem falhas ou ignorados. Log: `target/project_audit/2026-12-22-rdd-foreach/cargo-test.log`.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- `target` permaneceu em **130 GB**, abaixo do teto de 150 GB.

## Limites

O oracle usa uma execução local sem falhas artificiais de tarefa; não certifica exactly-once distribuído. Spark pode repetir efeitos durante retries/speculation e não ordena efeitos globais entre partições. O executor Rust permanece sequencial e local.
