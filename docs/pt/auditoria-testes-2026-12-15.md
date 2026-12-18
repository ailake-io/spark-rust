# Auditoria de testes — 15 de dezembro de 2026

Status: concluída; atualização 2026-12-15T23:06:19.

A rodada padrão terminou com 449 alvos aprovados e três falhas de asserção.
A investigação reproduziu uma dependência implícita de timezone no teste SQL
(passou com TZ=America/Sao_Paulo) e duas expectativas antigas de mensagem regex
(a classe retornada coincide com Spark 4.3.0 real nos três casos verificados).
A comparação adicional de 24 consultas coincidiu em todos os casos. Não foi
confirmada nova falha funcional nos cenários executados; isso não certifica
paridade completa com Spark nem elimina limitações já documentadas.

## Entrada e método

- Snapshot: `f0be80476448b8f636d9af6ef9ce461720df5710`, incluindo alterações locais já existentes em Cargo.lock, Connect, engine-platform e engine-sql. Os resultados descrevem esse snapshot do workspace, não uma árvore limpa do commit.
- Implementação preservada. Docker `spark-rust:local`, cópia de fonte congelada somente leitura; 3 CPUs, 6 GiB de memória, artefatos em diretório temporário separado.
- Compilação `cargo test --offline --locked --no-run`, duas tarefas por vez, debug/incremental desativados. Após os primeiros alvos, linker lld dentro do container e lotes de seis executáveis. Testes executados sequencialmente com `--test-threads=1 --nocapture`.
- Java 21, ffmpeg, PySpark client 4.3.0, pandas 2.x, pyarrow e cloudpickle preparados no container. Distribuição Spark 4.3.0 montada em `/opt/spark`; a suíte Rust não equivale a uma comparação diferencial completa nova com Spark.
- Limite de execução por alvo: 240 segundos; compilação: 1.800 segundos. RUST_MIN_STACK=16777216 (16 MiB). Executáveis temporários apagados após execução para controlar disco.
- Bibliotecas/binários com zero testes são explicitamente identificados; compilar não conta como cobertura funcional.

## Totais

- Alvos concluídos: **452/452**.
- Estados dos alvos: `{'passed': 449, 'test_failed': 3}`.
- Casos de teste: **1167 aprovados**, **3 falhos**, **0 ignorados**, conforme resumos dos executáveis.

| Pacote | Concluídos/planejados | Alvos aprovados | Alvos com falha/bloqueio | Testes aprovados/falhos |
|---|---:|---:|---:|---:|
| engine-core | 1/1 | 1 | 0 | 0/0 |
| engine-cluster | 2/2 | 2 | 0 | 3/0 |
| engine-sql | 234/234 | 233 | 1 | 605/1 |
| engine-ml | 2/2 | 2 | 0 | 90/0 |
| engine-rdd | 15/15 | 15 | 0 | 58/0 |
| engine-connect | 188/188 | 186 | 2 | 379/2 |
| engine-platform | 2/2 | 2 | 0 | 14/0 |
| engine-graph | 2/2 | 2 | 0 | 18/0 |
| engine-spi | 1/1 | 1 | 0 | 0/0 |
| spark-rust | 5/5 | 5 | 0 | 0/0 |

## Falhas e bloqueios

### engine-sql / native_sql_make_timestamp_compat

- Estado: `test_failed`; código `101`.
- Comando: `/home/thiago/.cargo/bin/cargo test --offline --locked -j 2 -p engine-sql --no-run --message-format=json --test native_sql_levenshtein_compat --test native_sql_like_escape_compat --test native_sql_listagg_compat --test native_sql_listagg_distinct_compat --test native_sql_locate_position_compat --test native_sql_make_timestamp_compat`.
- Log: `142-engine-sql-native_sql_make_timestamp_compat.test.log` no diretório de evidências.

```text

running 1 test
test make_timestamp_date_time_overload_stays_ltz_when_default_is_ntz ...
thread 'make_timestamp_date_time_overload_stays_ltz_when_default_is_ntz' (18500) panicked at crates/engine-sql/tests/native_sql_make_timestamp_compat.rs:25:5:
assertion `left == right` failed
  left: Timestamp(Microsecond, Some("UTC"))
 right: Timestamp(Microsecond, Some("America/Sao_Paulo"))
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
FAILED

failures:

failures:
    make_timestamp_date_time_overload_stays_ltz_when_default_is_ntz

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.36s

```

### engine-connect / native_connect_regexp_aliases

- Estado: `test_failed`; código `101`.
- Comando: `/home/thiago/.cargo/bin/cargo test --offline --locked -j 2 -p engine-connect --no-run --message-format=json --test native_connect_python_scalar_pandas_udf --test native_connect_python_udf --test native_connect_quote_soundex --test native_connect_regexp_aliases --test native_connect_regexp_count --test native_connect_regexp_extract`.
- Log: `387-engine-connect-native_connect_regexp_aliases.test.log` no diretório de evidências.

```text

running 2 tests
test connect_regexp_and_rlike_match_regexp_like_semantics ... ok
test connect_regexp_and_rlike_reject_invalid_patterns ...
thread 'connect_regexp_and_rlike_reject_invalid_patterns' (30418) panicked at crates/engine-connect/tests/native_connect_regexp_aliases.rs:160:9:
regexp: Spark SQL execution failed: Execution error: [INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` is invalid: "(". SQLSTATE: 22023 (Parsing error at position 1: Opening parenthesis without closing parenthesis)
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
FAILED

failures:

failures:
    connect_regexp_and_rlike_reject_invalid_patterns

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.04s

```

### engine-connect / native_connect_regexp_substr

- Estado: `test_failed`; código `101`.
- Comando: `/home/thiago/.cargo/bin/cargo test --offline --locked -j 2 -p engine-connect --no-run --message-format=json --test native_connect_regexp_replace --test native_connect_regexp_substr --test native_connect_replace --test native_connect_reverse --test native_connect_rollup_grouping_sets --test native_connect_schema_of_json_compat`.
- Log: `391-engine-connect-native_connect_regexp_substr.test.log` no diretório de evidências.

```text

running 2 tests
test connect_regexp_substr_matches_spark_capture_null_and_unicode_semantics ... ok
test connect_regexp_substr_rejects_invalid_pattern ...
thread 'connect_regexp_substr_rejects_invalid_pattern' (30549) panicked at crates/engine-connect/tests/native_connect_regexp_substr.rs:187:5:
unexpected error: Spark SQL execution failed: Execution error: [INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` is invalid: "(". SQLSTATE: 22023 (Parsing error at position 1: Opening parenthesis without closing parenthesis)
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
FAILED

failures:

failures:
    connect_regexp_substr_rejects_invalid_pattern

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.04s

```


## Investigação e repetições focadas

### engine-sql / native_sql_make_timestamp_compat

- classification: Teste depende implicitamente do timezone do ambiente
- initial: TZ=UTC da imagem: falhou esperando America/Sao_Paulo, recebeu UTC.
- rerun: Mesmo código e teste com TZ=America/Sao_Paulo: 1/1 passou (exit 0).
- finding: O teste só altera timestampType, sem definir spark.sql.session.timeZone. SparkSessionOptions::default detecta TZ. A primeira execução não comprova bug de make_timestamp; revela falta de portabilidade do teste.
- recommendation: Definir o timezone de sessão no teste ou explicitar o pré-requisito no runner/CI; implementação não foi alterada.
- log: rerun-make-timestamp-sao-paulo.log

### engine-connect / native_connect_regexp_aliases

- classification: Expectativa antiga de mensagem de erro no teste
- initial: Caso válido passou; padrão inválido foi rejeitado com INVALID_PARAMETER_VALUE.PATTERN, mas a asserção exige a substring regular expression.
- rerun: Repetição isolada reproduziu a mesma falha. Sondas reais contra Spark 4.3.0 e engine confirmaram a mesma classe INVALID_PARAMETER_VALUE.PATTERN para regexp, rlike e regexp_substr (3/3).
- finding: A rejeição de padrões inválidos funciona nos cenários testados; asserções textuais estão desatualizadas diante da classe Spark atual. Não há bug funcional de regex confirmado por estas falhas.
- recommendation: Atualizar os testes para checar a classe de erro esperada; testes e implementação não foram alterados.
- log: rerun-regex.log

### engine-connect / native_connect_regexp_substr

- classification: Expectativa antiga de mensagem de erro no teste
- initial: Caso válido passou; padrão inválido foi rejeitado com INVALID_PARAMETER_VALUE.PATTERN, mas a asserção exige a substring regular expression.
- rerun: Repetição isolada reproduziu a mesma falha. Sondas reais contra Spark 4.3.0 e engine confirmaram a mesma classe INVALID_PARAMETER_VALUE.PATTERN para regexp, rlike e regexp_substr (3/3).
- finding: A rejeição de padrões inválidos funciona nos cenários testados; asserções textuais estão desatualizadas diante da classe Spark atual. Não há bug funcional de regex confirmado por estas falhas.
- recommendation: Atualizar os testes para checar a classe de erro esperada; testes e implementação não foram alterados.
- log: rerun-regex.log


## Comparação end-to-end com Spark real

Spark de referência: **4.3.0**; **24/24 consultas coincidiram**.

- Spark clássico local[1] e spark-rust por PySpark Connect em processos distintos no Docker, timezone UTC.
- Comparação de schema simpleString, nomes de colunas e valores. Linhas comparadas como multiconjunto; floats arredondados a 12 casas decimais. Nulabilidade/metadata e ordem final de linhas não são certificadas por essa sonda.

| Caso | Resultado |
|---|---|
| arithmetic | igual |
| nulls | igual |
| strings | igual |
| dates | igual |
| math | igual |
| aggregates | igual |
| group_having | igual |
| join | igual |
| windows | igual |
| cte | igual |
| case | igual |
| arrays | igual |
| struct_fields | igual |
| lateral_view | igual |
| casts | igual |
| decimal_math | igual |
| distinct | igual |
| sort_limit | igual |
| range_union | igual |
| json | igual |
| hashes | igual |
| duplicate_names | igual |
| interval_string | igual |
| timestamp_numeric | igual |

Casos negativos regex: **3/3** retornaram a mesma classe de erro Spark/engine (`INVALID_PARAMETER_VALUE.PATTERN`).

SQLs e resultados completos: `e2e-spark-comparison.json`; erros: `e2e-negative-comparison.json`. Não substitui a auditoria diferencial completa dos 1.307 exemplos.

## Doctests

- `cargo test --offline --locked --workspace --doc -j 2` terminou com exit 0.
- As nove bibliotecas executaram zero doctests. É uma lacuna de cobertura documental, não validação de exemplos. Log: `doctests.log`.

## Alvos sem testes

- `engine-core / engine_core`: compila e inicia, mas executa zero casos.
- `engine-spi / engine_spi`: compila e inicia, mas executa zero casos.
- `engine-graph / engine_graph`: compila e inicia, mas executa zero casos.
- `engine-ml / engine_ml`: compila e inicia, mas executa zero casos.
- `spark-rust / connect`: compila e inicia, mas executa zero casos.
- `spark-rust / master`: compila e inicia, mas executa zero casos.
- `spark-rust / spark-rust`: compila e inicia, mas executa zero casos.
- `spark-rust / sql`: compila e inicia, mas executa zero casos.
- `spark-rust / worker`: compila e inicia, mas executa zero casos.

## Limites da conclusão

- Aprovação indica que as asserções existentes passaram nesse ambiente. Não certifica equivalência completa com Spark, todos os tipos/erros, desempenho, segurança ou produção.
- ML/Graph locais e testes de cluster cobrem escopos distintos. Passar a suíte local não demonstra treino ou GraphX distribuídos.
- Algumas asserções registram diferenças conhecidas: Avro sem schema aceita bytes próprios para literais nuláveis, e YCCK aceita tolerância de pixels. Esses testes verdes não comprovam igualdade byte a byte com Spark.
- UI no navegador, todas as combinações de formatos/clouds, testes de carga prolongada e suites de features opcionais não estão cobertos por esta rodada de alvos padrão.
- O teste native_connect_jvm_udf usa bridge gRPC simulado em processo; sua aprovação não valida todos os providers do sidecar Java real.
- A execução não adiciona nem corrige funcionalidades. Falhas serão registradas antes de qualquer correção e precisam ser interpretadas com o cenário do teste.
- As sondas anteriores de limitações RDD/streaming/Connect/Avro/Protobuf/YCCK/failover estão registradas separadamente em `target/spark_diff/COORDINATION.md`, seção de reprodução Docker; não são somadas novamente a esta rodada.

## Evidências

- Logs e resultados preservados em `target/project_audit/2026-12-15/` (artefatos locais, não versionados).
- `tasks.json`: inventário; `progress.jsonl`: eventos; `summary.json`: estados dos alvos; `*.build.log` e `*.test.log`: saídas completas.
- `head.txt`, `input-changes.patch`, `snapshot-manifest.json` e `source-snapshot.tar.gz` preservam a identidade e os fontes de entrada. `environment.txt` e `image-id.txt` registram as ferramentas. O checkout avançou durante os testes; esta auditoria vale para o snapshot de entrada, não automaticamente para alterações posteriores.
