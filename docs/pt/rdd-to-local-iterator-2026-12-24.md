# RDD `toLocalIterator` — validação Spark 4.3.0

Data: 2026-12-24. Oráculo: `apache/spark:4.3.0`, Python 3.10.12, `local[2]`, Docker sem rede, 1 CPU e 2 GiB.

## Resultado

Spark não executa a lineage ao criar o iterator. O primeiro `next()` executa a primeira partição; consumir o restante visita as partições seguintes. Uma nova iteração sem cache recalcula a lineage. Quatro partições vazias ainda recebem quatro callbacks. Com `prefetchPartitions` ligado ou desligado, os valores e a ordem foram iguais; a criação do iterator não acionou callbacks.

O Rust removia a agenda de prefetch da construção e deixa a primeira partição ser avaliada sob demanda. Os três testes focados passaram e a suíte completa `cargo test --offline -p engine-rdd` passou.

O iterator Rust permanece local: prefetch usa uma thread e no máximo uma partição futura. Isso não reproduz execução remota nem agendamento Spark. Erros são retornados como `RddError`; a superfície PySpark do oráculo apresenta `Py4JJavaError`.

## Evidência

- Teste Rust: `crates/engine-rdd/tests/native_rdd_to_local_iterator_compat.rs` (3/3).
- Oráculo: `crates/engine-rdd/tests/reference/RddToLocalIteratorReference.py`.
