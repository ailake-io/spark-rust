# RDD estatísticas — 2026-12-24

## Resultado da comparação

O oráculo Docker Spark 4.3.0/PySpark 3.10.12 comparou `stats`, `variance`, `stdev`, `sampleVariance` e `sampleStdev` em dados fracionários, singleton, entrada vazia, NaN, infinito e partições separadas. Para `[0.5, 1.5, -2.5, 4.5, 8.5]` em três partições, Spark retornou contagem 5, média 2.5, soma 12.5, variância populacional 14 e variância amostral 17.5.

RDD vazio mantém média/soma 0, mínimo `+inf` e máximo `-inf`, mas suas variâncias e desvios são NaN. Singleton tem variância populacional/desvio 0 e variância amostral/desvio amostral NaN. NaN afeta média, soma e variâncias; as comparações ordenadas deixam min/max em 1 para `[NaN,1]` e `[1,NaN]`. `[+inf,1]` em uma partição produz média/soma NaN, enquanto os mesmos valores em duas partições produzem `+inf`, conforme a combinação de `StatCounter` por partição.

Log e casos adicionais: `target/project_audit/2026-12-24-rdd-native-parity/spark-rdd-stats.log`.

## Correção no motor Rust

`DoubleStats` agora segue a atualização de média e `m2` de Spark, deriva soma como `mean * count`, combina contadores com os mesmos ramos de `StatCounter.mergeStats` e atualiza min/max por comparação ordenada. Variância vazia e variância amostral com zero ou um valor retornam NaN.

## Validação

- `native_rdd_stats_compat`: 4/4 passaram.
- `native_rdd_mean_compat`: 2/2 passaram.
- Referência reproduzível: `crates/engine-rdd/tests/reference/RddStatsReference.py`.

O executor e a combinação de partições continuam locais; retries e ordem de conclusão distribuída não foram avaliados.
- Suíte completa `cargo test --offline -j 2 -p engine-rdd`: 198/198 passaram; `cargo fmt -p engine-rdd -- --check` passou.
