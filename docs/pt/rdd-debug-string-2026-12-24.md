# RDD `toDebugString` — Spark 4.3.0

Data: 2026-12-24. Oráculo: Spark 4.3.0 em Docker, `local[2]`.

## Resultado

Spark inclui a linhagem completa na descrição, preserva o nome de RDDs ancestrais e não executa callbacks ao consultar `toDebugString`. Uma entrada vazia conserva o nome e quatro partições. O wrapper PySpark retorna `bytes`.

O Rust antes exibia apenas o ID, nome e contagem do RDD atual. Agora cada transformação nativa registra seus pais e a saída de `to_debug_string()` percorre essa linhagem sem executar partições. Os testes confirmam que a transformação filtrada e o ancestral nomeado aparecem, a consulta deixa a contagem de callbacks em zero e a ação posterior executa três valores.

O retorno Rust permanece `String`; o wrapper PySpark do Spark retorna `bytes`. A representação Rust registra ID, nome e quantidade de partições por ancestral, mas não reproduz os nomes de classe/operação e locais de origem que o Spark imprime. A equivalência validada cobre árvore de dependências, nomes, partições e laziness.

## Verificação

- `native_rdd_debug_string_compat`: 1/1.
- `native_rdd_name_compat`: 3/3.
- Suíte completa: `cargo test --offline -j 2 -p engine-rdd --quiet` passou sem falhas.
- Formatação: `cargo fmt -p engine-rdd -- --check` passou.
- Oráculo: `crates/engine-rdd/tests/reference/RddDebugStringReference.py`.
