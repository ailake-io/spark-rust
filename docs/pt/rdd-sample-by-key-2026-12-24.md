# RDD `sampleByKey` — 2026-12-24

## Resultado da comparação

O oráculo `apache/spark:4.3.0` com PySpark 3.10.12 e `local[2]` confirmou a amostragem com seed 2024. Sem reposição, as frações `a=.5`, `b=1`, `c=.4`, `d=0` retornaram `a2,a4,a5` e todos os cinco valores de `b`. Com reposição, Spark retornou seis cópias de valores de `a`, seis de `b` e uma de `c`, na ordem do RDD de origem. Os valores completos estão em `target/project_audit/2026-12-24-rdd-native-parity/sample-by-key-spark.log`.

Frações 0, 1 e 1.5 também foram comparadas. Sem reposição, 1 e 1.5 mantêm todos os registros; com reposição, 1 gera uma cópia para o registro único e 1.5 usa a distribuição Poisson. Com média 21, a referência produziu 15 cópias. Entrada vazia, partições vazias e ações repetidas mantiveram o resultado estável. Fração ausente falha somente quando a partição é avaliada.

## Correção no motor Rust

`sample_by_key` agora segue o `RDDStratifiedSampler` de Spark: cada partição inicializa `PythonRandom` com `seed XOR split`, consome dez sorteios de aquecimento e usa o mesmo gerador nas chaves daquela partição. Sem reposição, compara `random() < fraction`; com reposição, porta o algoritmo Poisson Knuth para média menor que 20 e a soma de exponenciais para média igual ou maior que 20. A saída preserva a ordem dos registros e a metadata de partitioner.

Taxas negativas e não finitas são rejeitadas localmente para evitar distribuição indefinida ou não terminante. Spark também rejeita taxas negativas; o caso positivo infinito com reposição não é executado pelo motor Rust.

## Validação

- Oracle Docker Spark 4.3.0: seed, limites, média Poisson 21, erro lazy para chave sem fração e partições vazias.
- `native_rdd_sample_by_key_compat`: 6/6 passaram, incluindo lookup com pruning de partição.
- Referência reproduzível: `crates/engine-rdd/tests/reference/RddSampleByKeyReference.py`.

O scheduler permanece local; retries e execução distribuída não fazem parte desta validação.
- Suíte completa `cargo test --offline -j 2 -p engine-rdd`: 198/198 passaram; `cargo fmt -p engine-rdd -- --check` passou.
