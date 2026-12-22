# RDD.flatMapValues — 2026-12-22

## Verificação Spark 4.3.0

O oráculo `apache/spark:4.3.0`/PySpark em `local[2]` comparou cinco pares em três partições. Os valores produziram zero, um ou vários itens, inclusive duplicatas. Spark e Rust retornaram as partições `[(1,1),(1,2)]`, `[(1,3)]` e `[(3,4),(3,4),(3,5)]`, preservando chave, ordem e três partições. Callback lazy recebeu cinco entradas; transformar toda saída em vazia manteve as três partições, e uma entrada vazia de quatro partições continuou com quatro.

PySpark também preservou o `HashPartitioner(4)` de uma origem particionada. A API Rust não expõe partitioner metadata, embora a transformação local mantenha os pares em suas partições de entrada. O comportamento testado já coincidia; não houve mudança de produção.

## Validação

- Referência PySpark 4.3.0: `crates/engine-rdd/tests/reference/RddFlatMapValuesReference.py`; log em `target/project_audit/2026-12-22-rdd-flat-map-values/spark-reference.log`.
- Testes focais: **2/2**.
- Suíte `engine-rdd`: **81/81 testes em 29 grupos**, zero falhas ou ignorados.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check` passaram.
- Catálogo PySpark RDD: 106 registros; inventário: 1.948 linhas; sete campos por linha.
- Target permaneceu em **130 GB**, abaixo do teto de 150 GB.

O teste compara callbacks locais e partições locais. Não certifica callbacks Python, retries, scheduling distribuído, limites de memória ou todos os tipos/overloads de chave.
