# RDD.countByKey — 2026-12-22

## Verificação Spark 4.3.0

No oráculo `apache/spark:4.3.0`/PySpark em `local[2]`, seis pares em quatro partições resultaram em `{1: 3, 2: 2, 3: 1}`. Duplicatas na mesma partição e em partições diferentes foram contadas. Entrada vazia retornou `{}`. Um acumulador ficou em zero antes da ação e registrou seis chamadas depois de `countByKey`.

O Rust já coincidia nos casos locais; não houve mudança de produção. O resultado é `HashMap<K, u64>` (a ordem de iteração não é contratual), enquanto PySpark retorna um dicionário com inteiros Python. Estouro de `u64`, tipos especiais de chave, retries e execução distribuída não foram cobertos.

## Validação

- Referência PySpark 4.3.0: `crates/engine-rdd/tests/reference/RddCountByKeyReference.py`; log em `target/project_audit/2026-12-22-rdd-count-by-key/spark-reference.log`.
- Testes focais: **2/2**.
- Suíte `engine-rdd`: **75/75 testes em 26 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.
