# RDD `sampleByKeyExact` — validação Spark 4.3.0

Data: 2026-12-24. Oráculo: `apache/spark:4.3.0`, Scala 2.13.18, PySpark/Python 3.10.12, `local[2]`, Docker sem rede, 1 CPU e 2 GiB. A fixture chama a API Java/Scala por meio de `_jsc.parallelizePairs` porque `sampleByKeyExact` não faz parte da API Python do RDD.

## Resultado

O diferencial confirmou a saída com seed `2024` para amostragem com e sem reposição, repetição determinística, frações negativas e NaN, chave sem fração, chave com fração zero e entrada vazia. O RDD de saída manteve quatro partições no caso principal e três na entrada vazia. Os quatro testes focados e a suíte completa `cargo test --offline -p engine-rdd` passaram.

Sem reposição, o Rust agora segue o fluxo Spark 4.3: `BinomialBounds` streaming com `delta=5e-5`, RNG XORShift reiniciado por partição, waitlist por chave, cálculo do threshold e replay do RNG. A seleção direta dos menores valores aleatórios não era equivalente em todos os casos.

Spark 4.3 tem um comportamento de borda observável que também foi preservado: na primeira ocorrência de uma chave, `numItems=0` faz o limite produzir NaN. Para uma chave de fração zero com duas linhas e seed `2024`, a primeira linha pode voltar no replay porque o threshold usa o segundo valor da sequência; o oráculo retorna `d0`. Uma chave isolada de uma linha retorna vazia. Isso decorre do algoritmo Spark, não de uma regra geral de taxa zero.

Com reposição, a implementação mantém o fluxo de PoissonBounds, waitlist e replay por partição existente. Limites locais de segurança: até 5 milhões de linhas, itens de waitlist ou cópias de saída. A execução nativa continua local e não reproduz scheduler distribuído.

## Evidência

- Teste Rust: `crates/engine-rdd/tests/native_rdd_sample_by_key_exact_compat.rs` (4/4).
- Oráculo: `crates/engine-rdd/tests/reference/RddSampleByKeyExactReference.py`.
- Fonte Spark 4.3: `StratifiedSamplingUtils.scala`, limites e replay por partição.
