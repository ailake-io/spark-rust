# Reúso do shuffle em `subtract` — Spark 4.3.0

Data: 2026-12-26. `Rdd::subtract` e `subtract_with_partitions` agora montam o
shuffle inteiro na primeira partição solicitada e reutilizam os buckets nas
demais partições e ações posteriores. A filtragem, as duplicatas sobreviventes,
o particionamento e a ordem local de cada bucket permanecem iguais.

## Referência Spark

O oracle Docker `apache/spark:4.3.0`, com master `local[2]`, usou os pais
`[1, 1, 2, 3, 4]` e `[2, 9, 9]`, com 3 e 2 partições. `subtract(..., 13)` ficou
lazy; a primeira coleta retornou `[1, 1, 3, 4]` e acumulou 8 chamadas nos pais.
A segunda coleta retornou os mesmos valores sem novas chamadas. O log está em
`target/project_audit/2026-12-26-rdd-subtract-shuffle/spark-4.3.0.log`.

## Implementação e validação

- `native_rdd_subtract_shuffle_reuse_compat` confirma lazy evaluation, oito
  callbacks na primeira ação e nenhum adicional na segunda.
- `cargo test --offline -j 2 -p engine-rdd --quiet`: 243 testes passaram em 75
  alvos; nenhum falhou.
- `git diff --check` passou.
- `cargo fmt -p engine-rdd -- --check` continua encontrando divergências de
  formatação preexistentes em `engine-rdd` e arquivos adjacentes. O teste novo
  foi formatado sem reformatar esses arquivos.

## Limite restante

O shuffle local retém todos os buckets em memória até o RDD ser descartado,
como já ocorria com `subtractByKey`. Isso valida o reúso no executor local Rust;
spill, eviction, retries, speculation e execução em scheduler distribuído
continuam fora desta entrega.
