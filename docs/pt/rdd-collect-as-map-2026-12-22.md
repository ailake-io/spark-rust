# RDD.collectAsMap — 2026-12-22

## Verificação Spark 4.3.0

O oráculo `apache/spark:4.3.0`/PySpark em `local[2]` verificou chaves duplicadas na mesma partição e em partições posteriores. `collectAsMap` retornou o último valor coletado para cada chave: `{1: "later_partition", 2: "b"}`. Para um RDD vazio retornou `{}`. Uma lineage transformada não executou antes da ação; `collectAsMap` acionou as quatro entradas.

O Rust já coincidia nesses casos, sem alteração de produção. As chaves Rust precisam implementar `Eq + Hash`; a coleta retorna um `HashMap` cujo percurso/ordem não faz parte da equivalência observada. O teste é local e não valida limites de memória do driver, scheduling distribuído ou retries.

## Validação

- Referência PySpark 4.3.0: `crates/engine-rdd/tests/reference/RddCollectAsMapReference.py`; log em `target/project_audit/2026-12-22-rdd-collect-as-map/spark-reference.log`.
- Testes focais: **2/2**.
- Suíte `engine-rdd`: **73/73 testes em 25 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.
