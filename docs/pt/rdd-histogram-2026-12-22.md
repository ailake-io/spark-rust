# Verificação de RDD.histogram — 2026-12-22

## Resultado

O comportamento local foi comparado com PySpark/Spark 4.3.0 em Docker. Os resultados de buckets inteiros, floats, limites explícitos, entrada constante, vazia e valores especiais foram verificados. O diferencial encontrou duas divergências e ambas foram corrigidas em `engine-rdd`.

- `histogram(4)` para `[-2, 0, 1.5, 3, 8]` devolve limites `[-2, 0.5, 3, 5.5, 8]` e contagens `[2, 1, 1, 1]`.
- Valores inteiros `[0, 1, 2, 3, 4]` devolvem limites `[0, 1, 2, 3, 4]` e contagens `[1, 1, 1, 2]`; o último bucket inclui o limite superior.
- Um RDD constante `[5, 5, 5]` devolve `[5, 5]` e `[3]`.
- Buckets explícitos `[-2, 0, 2, 8]` contam `[1, 2, 3]`; valores fora da faixa não entram.
- NaN é ignorado ao calcular os limites e as contagens. `[NaN, 1]` e `[1, NaN]` devolvem um único bucket constante `[1, 1]` com contagem `[1]`. Um RDD vazio ou contendo somente NaN falha.
- Infinito, zero buckets e limites fora de ordem falham. NaN nos limites explícitos também falha, esteja no começo ou no fim.
- NaN nos valores de `histogram_by_buckets` não é contado; um RDD somente de NaN com limites finitos resulta em contagens zero.
- A origem transformada é executada duas vezes para buckets uniformes não constantes, como no Spark. O caso constante usa a contagem obtida na primeira passagem.

## Correções

`histogram` agora pula NaN durante a agregação de min/max, mantendo a rejeição de infinito e da entrada sem valores finitos. `histogram_by_buckets` agora rejeita NaN em qualquer limite e ignora NaN nos dados.

## Validação

- Oráculo: `apache/spark:4.3.0`, `spark-submit --master local[2]`, sem rede, 1 CPU e 2 GiB. Fixture: `crates/engine-rdd/tests/reference/RddHistogramReference.py`.
- Evidência: `target/project_audit/2026-12-22-rdd-histogram/spark-reference-final.log`.
- Log da suíte: `target/project_audit/2026-12-22-rdd-histogram/cargo-test.log`.
- Teste focal: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd --test native_rdd_histogram_compat` — 4/4.
- Suíte: `CARGO_TARGET_DIR=target/graph-parity71 cargo test --offline -j 2 -p engine-rdd` — 102/102 testes em 36 grupos, sem falhas ou ignorados.
- `cargo fmt -p engine-rdd` aplicado; `git diff --check` passou. O check inicial do rustfmt apontou apenas a formatação do teste novo, corrigida antes da suíte completa.

As classes/strings de erro Rust não são a exceção Python `ValueError`. O executor é local e não reproduz retries, scheduling ou shuffle distribuído do Spark. A API Rust separa buckets explícitos (`histogram_by_buckets`) da forma uniforme (`histogram`).
