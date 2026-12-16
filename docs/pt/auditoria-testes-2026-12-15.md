# Auditoria de testes — 15 de dezembro de 2026

Status: em execução; atualização 2026-12-15T21:47:36.

## Entrada e método

- Snapshot: `f0be80476448b8f636d9af6ef9ce461720df5710`, incluindo alterações locais já existentes em Cargo.lock, Connect, engine-platform e engine-sql. Os resultados descrevem esse snapshot do workspace, não uma árvore limpa do commit.
- Implementação preservada. Docker `spark-rust:local`, cópia de fonte congelada somente leitura; 3 CPUs, 6 GiB de memória, artefatos em diretório temporário separado.
- Compilação `cargo test --offline --locked --no-run`, duas tarefas por vez, debug/incremental desativados. Após os primeiros alvos, linker lld dentro do container e lotes de seis executáveis. Testes executados sequencialmente com `--test-threads=1 --nocapture`.
- Java 21, ffmpeg, PySpark client 4.3.0, pandas 2.x, pyarrow e cloudpickle preparados no container. Distribuição Spark 4.3.0 montada em `/opt/spark`; a suíte Rust não equivale a uma comparação diferencial completa nova com Spark.
- Limite de execução por alvo: 240 segundos; compilação: 1.800 segundos. RUST_MIN_STACK=16777216 (16 MiB). Executáveis temporários apagados após execução para controlar disco.
- Bibliotecas/binários com zero testes são explicitamente identificados; compilar não conta como cobertura funcional.

## Totais

- Alvos concluídos: **301/452**.
- Estados dos alvos: `{'passed': 300, 'test_failed': 1}`.
- Casos de teste: **896 aprovados**, **1 falhos**, **0 ignorados**, conforme resumos dos executáveis.

| Pacote | Concluídos/planejados | Alvos aprovados | Alvos com falha/bloqueio | Testes aprovados/falhos |
|---|---:|---:|---:|---:|
| engine-core | 1/1 | 1 | 0 | 0/0 |
| engine-cluster | 0/2 | 0 | 0 | 0/0 |
| engine-sql | 234/234 | 233 | 1 | 605/1 |
| engine-ml | 2/2 | 2 | 0 | 90/0 |
| engine-rdd | 15/15 | 15 | 0 | 58/0 |
| engine-connect | 44/188 | 44 | 0 | 111/0 |
| engine-platform | 2/2 | 2 | 0 | 14/0 |
| engine-graph | 2/2 | 2 | 0 | 18/0 |
| engine-spi | 1/1 | 1 | 0 | 0/0 |
| spark-rust | 0/5 | 0 | 0 | 0/0 |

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


## Investigação e repetições focadas

### engine-sql / native_sql_make_timestamp_compat

- classification: Teste depende implicitamente do timezone do ambiente
- initial: TZ=UTC da imagem: falhou esperando America/Sao_Paulo, recebeu UTC.
- rerun: Mesmo código e teste com TZ=America/Sao_Paulo: 1/1 passou (exit 0).
- finding: O teste só altera timestampType, sem definir spark.sql.session.timeZone. SparkSessionOptions::default detecta TZ. A primeira execução não comprova bug de make_timestamp; revela falta de portabilidade do teste.
- recommendation: Definir o timezone de sessão no teste ou explicitar o pré-requisito no runner/CI; implementação não foi alterada.
- log: rerun-make-timestamp-sao-paulo.log


## Alvos sem testes

- `engine-core / engine_core`: compila e inicia, mas executa zero casos.
- `engine-spi / engine_spi`: compila e inicia, mas executa zero casos.
- `engine-graph / engine_graph`: compila e inicia, mas executa zero casos.
- `engine-ml / engine_ml`: compila e inicia, mas executa zero casos.

## Limites da conclusão

- Aprovação indica que as asserções existentes passaram nesse ambiente. Não certifica equivalência completa com Spark, todos os tipos/erros, desempenho, segurança ou produção.
- ML/Graph locais e testes de cluster cobrem escopos distintos. Passar a suíte local não demonstra treino ou GraphX distribuídos.
- Algumas asserções registram diferenças conhecidas: Avro sem schema aceita bytes próprios para literais nuláveis, e YCCK aceita tolerância de pixels. Esses testes verdes não comprovam igualdade byte a byte com Spark.
- UI no navegador, todas as combinações de formatos/clouds, testes de carga prolongada e suites de features opcionais não estão cobertos por esta rodada de alvos padrão.
- O teste native_connect_jvm_udf usa bridge gRPC simulado em processo; sua aprovação não valida todos os providers do sidecar Java real.
- A execução não adiciona nem corrige funcionalidades. Falhas serão registradas antes de qualquer correção e precisam ser interpretadas com o cenário do teste.
- As sondas anteriores de limitações RDD/streaming/Connect/Avro/Protobuf/YCCK/failover estão registradas separadamente em `target/spark_diff/COORDINATION.md`, seção de reprodução Docker; não são somadas novamente a esta rodada.

## Evidências

- Durante a execução: `/tmp/spark-rust-audit-20261215-BXZyHc/results/`.
- `tasks.json`: inventário; `progress.jsonl`: eventos; `summary.json`: estados dos alvos; `*.build.log` e `*.test.log`: saídas completas.
- Snapshot e patch de entrada preservados temporariamente para distinguir mudanças concorrentes. Logs serão copiados para `target/project_audit/2026-12-15/` ao terminar.
