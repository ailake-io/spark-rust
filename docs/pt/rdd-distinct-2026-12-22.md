# RDD.distinct — 2026-12-22

## Comparação Spark 4.3.0 e correção

O oráculo `apache/spark:4.3.0`/PySpark em `local[2]` recebeu sete valores com duplicatas em três partições. `distinct()` manteve três partições e produziu `[[3], [1,4], [2,5]]`; `distinct(5)` produziu `[[5], [1], [2], [3], [4]]`. Um RDD vazio com quatro partições permaneceu vazio com quatro partições.

Um acumulador da lineage contou **7** chamadas na primeira ação `collect` e continuou em **7** após uma segunda ação. O Rust anterior recalculava todas as partições de origem para cada partição de saída. Corrigi a operação para materializar o shuffle local uma vez e reutilizá-lo; os testes confirmam sete chamadas totais também em duas ações. Adicionei `distinct_with_partitions` para o parâmetro explícito de PySpark.

## Limites

O resultado do shuffle local é mantido em memória em vez de usar os arquivos de shuffle persistidos do Spark. O RDD Rust requer `Eq + Hash`, então `f64` não pode ser usado diretamente. A distribuição observada cobre valores inteiros; não certifica todos os hashers/tipos Python, retries nem execução distribuída.

## Validação

- Oráculo PySpark 4.3.0: `crates/engine-rdd/tests/reference/RddDistinctReference.py`; log final em `target/project_audit/2026-12-22-rdd-distinct/spark-reference-final.log`.
- Testes focais: **2/2**.
- Suíte `engine-rdd`: **79/79 testes em 28 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.
