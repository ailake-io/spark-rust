# Ações aproximadas de RDD — Spark 4.3.0

Data: 2026-12-24. Oráculo: Spark 4.3.0 em Docker, Python 3.10, `local[2]`.

## Diferenciais

Com todas as quatro partições concluídas, Spark e Rust retornam limites exatos: `countApprox` 8, `sumApprox` 36 e `meanApprox` 4.5, com confiança 1 e `low == high`. Em um RDD vazio com quatro partições, as três ações retornam zero exato.

Com timeout de 0 ou 10 ms e partições lentas, nenhuma partição termina: soma/média retornam mean 0, confidence 0 e limites infinitos; a estimativa interna de contagem tem o mesmo intervalo. O wrapper PySpark de `countApprox` retorna um `int`, sem expor o objeto `PartialResult`.

Também foram testadas execuções parciais. Com uma partição pronta e três lentas (16 valores, quatro partições, timeout 100 ms), os `BoundedDouble` internos do Spark retornam:

| Ação | Mean inicial | Confidence | Low | High |
| --- | ---: | ---: | ---: | ---: |
| `countApprox` interno | 16 | 0.8 | `-∞` | `+∞` |
| `sumApprox` | 40 | 0.8 | `-∞` | `+∞` |
| `meanApprox` | 2.5 | 0.8 | 1.4428405654644856 | 3.5571594345355146 |

Com duas partições prontas, os limites finitos de Spark e Rust também coincidem: count estimado 16 em `[-8.62146829740281, 40.621468297402814]`; soma estimada 72 em `[-58.8648990625077, 202.8648990625077]`; média estimada 4.5 em `[3.2746399342367667, 5.725360065763233]`. Depois que todas terminam, os finais são count 16, sum 136 e mean 8.5, exatos.

## Correção no motor

O código Rust anterior calculava `countApprox` com um intervalo Poisson diferente do caminho Spark e calculava `sumApprox` sobre linhas, não sobre uma soma por partição. O PySpark 4.3 implementa `countApprox` contando cada partição e somando essas contagens; `sumApprox` soma cada partição antes de estimar. Rust agora usa a mesma unidade de amostragem e o mesmo estimador para as duas ações. `meanApprox` continua amostrando os valores individuais, como Spark.

O motor Rust retorna `BoundedDouble` para `count_approx`, enquanto PySpark expõe somente o inteiro convertido do mean estimado. A execução permanece local; quantidade de workers e agendamento não reproduzem o scheduler distribuído do Spark. Os testes fixam um ou dois callbacks rápidos e atrasam as partições restantes para comparar os campos do intervalo.

## Verificação

- `native_rdd_approx_actions_compat`: 5/5; inclui timeout sem partição concluída e intervalos com uma ou duas partições concluídas.
- `cargo test --offline -j 2 -p engine-rdd --lib`: 25/25.
- Formatação: `cargo fmt -p engine-rdd -- --check` passou.
- Oráculo: `crates/engine-rdd/tests/reference/RddApproxActionsReference.py`.
