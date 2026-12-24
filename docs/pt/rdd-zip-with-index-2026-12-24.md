# RDD `zipWithIndex` — 2026-12-24

## Resultado da comparação

No Spark 4.3.0, a criação de `zipWithIndex` em RDDs com várias partições executa uma contagem em todas as partições, inclusive a última e as vazias. Cada ação materializa a linhagem de novo. Com uma partição, a construção não executa a origem. Com zero partições, o resultado é vazio.

Para quatro partições, em que a segunda e a quarta ficam vazias, Spark registra 4 callbacks na construção, 8 após o primeiro `collect` e 12 após o segundo. Os índices produzidos são `[((0, 0), 0), ((0, 1), 1), ((2, 4), 2), ((2, 5), 3)]`. Evidência: `target/project_audit/2026-12-24-rdd-native-parity/zip-with-index-spark.log`.

## Correção no motor Rust

`zip_with_index` agora conta todas as partições quando há mais de uma e continua calculando offsets por prefixo. Mantém a avaliação lazy no caso de uma partição e não faz trabalho com zero partições. Os testes também cobrem ações repetidas e partições vazias.

## Validação

- Oráculo Docker Spark 4.3.0 confirmou contagens, valores, uma partição e zero partições.
- Testes Rust focais: 5/5 passaram (3 unitários no crate e 2 de integração), incluindo partições vazias, ações repetidas, uma partição e zero partições.

O executor local ainda usa `i64` com aritmética wrapping, enquanto os índices Python têm precisão inteira ilimitada; a divergência só aparece além do limite representável em memória pelo runtime local.
Referência reproduzível: `crates/engine-rdd/tests/reference/RddZipWithIndexReference.py`.
