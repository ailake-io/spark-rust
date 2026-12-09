# Spark Rust

Um motor de dados em Rust, com execução local sem JVM e uma fronteira opcional
de processo para extensões que realmente dependem de Java/Scala.

Todo recurso que possa ser implementado com protocolos abertos e código nativo
pertence ao motor Rust. O plugin JVM atende apenas código Java/Scala ou JARs
sem substituto nativo; ele não serve de fallback para funções ainda ausentes
no motor.

O motor já oferece execução local em Rust, SQL colunar via DataFusion/Arrow e
um servidor Spark Connect baseado no protocolo 4.3.0. A compatibilidade ainda é
parcial: veja o [roadmap](docs/roadmap.md) e os [inventários por API e função](compat/spark-4.3.0/SOURCES.md)
para recursos implementados, lacunas e diferenças ainda sob auditoria.

## Começar

```sh
cargo run -p spark-rust
```

O workspace não depende de JDK ou JNI. O núcleo não conhece tipos Java. Veja
[docs/architecture.md](docs/architecture.md) e
[docs/roadmap.md](docs/roadmap.md) para os limites e próximos passos.

O caminho SQL usa DataFusion e funções Spark nativas em Rust. Veja a consulta
de demonstração com `cargo run -p spark-rust --bin sql`. A sessão lê texto,
CSV, JSON, Arrow IPC, Avro e Parquet, grava CSV, JSON e Parquet, aceita lotes Arrow
diretamente do Rust e permite DDL/DML/comandos que o backend já implemente.
RDDs podem virar DataFrames Arrow com `NativeSession::read_rdd` (encoder
explícito) ou `read_rdd_inferred` (escalares e tuplas primitivas), preservando
as partições e sem passar pela JVM.
RDDs com tipos `serde` podem materializar checkpoints confiáveis em disco local
com `checkpoint_to(path)`; esse formato Rust não é intercambiável com checkpoints
do Spark na JVM.
`NativeQuery` também oferece transformações DataFrame lazy (`filter`, `select`,
`with_column`, `aggregate`, joins, ordenação, limite e operações de conjunto),
com expressões escalares, agregadas e de janela nativas.
`to_date`, `to_time`, `to_timestamp`, `to_timestamp_ltz`, `to_timestamp_ntz`,
`make_timestamp_ntz`, `try_make_timestamp_ntz`, `make_timestamp_ltz`,
`try_make_timestamp_ltz`, `make_timestamp`, `try_make_timestamp`,
`timestamp_micros`, `timestamp_millis`,
`timestamp_seconds`, `timestamp_nanos`, `make_date`, `make_time`,
`date_from_unix_date`, `unix_nanos`, `try_to_timestamp`, `try_to_date` e
`try_to_time`, `time_from_micros`, `time_from_millis`, `time_from_seconds`,
`time_to_micros`, `time_to_millis`, `time_to_seconds`, `time_diff` e
`time_trunc`, `dayname`, `date_format`, `convert_timezone`, `curdate`,
`current_timezone`, `localtimestamp`, `from_unixtime`, `unix_timestamp`,
`to_unix_timestamp`, `months_between`, `year`, `month`, `day`, `dayofmonth`, `dayofweek`,
`dayofyear`, `weekday`, `weekofyear` e `quarter` estão disponíveis em SQL,
Connect e como
expressões Rust. Padrões Spark comuns são traduzidos para Chrono, e coerções,
tratamento de erros e precisão continuam sob auditoria.
`timestamp_nanos` exige `spark.sql.timestampNanosTypes.enabled=true`, opção
desligada por padrão e configurável na sessão nativa.
`make_timestamp` seleciona LTZ ou NTZ conforme `spark.sql.timestampType`;
LTZ é o padrão e NTZ pode ser selecionado na sessão nativa.
No Spark Connect, `unionByName` pode alinhar colunas por nome e preencher
colunas ausentes com `NULL`, preservando a ordem de saída do lado esquerdo.
`withColumns` avalia todas as expressões contra o DataFrame de entrada, como
uma única projeção.
`describe()` também monta as cinco estatísticas básicas em plano SQL nativo
para colunas numéricas e de texto.
`summary()` aceita métricas escolhidas, contagens distintas e percentis
aproximados, executados por agregações nativas.
As relações Connect `stat.cov` e `stat.corr` também são calculadas no motor
Rust; correlação aceita o método Pearson.
`stat.approxQuantile` retorna a estrutura de arrays esperada pelo protocolo e
ignora valores nulos e NaN ao calcular os quantis.
Isso amplia a execução nativa, mas ainda não declara paridade completa com a
gramática nem com a semântica do Spark SQL 4.3.0.

## Spark Connect

O servidor gRPC nativo usa o protocolo oficial Spark Connect 4.3.0 e pode ser
iniciado com:

```sh
cargo run -p spark-rust --bin connect
```

O endpoint padrão é `127.0.0.1:15002`; `SPARK_RUST_CONNECT_ADDR` altera o
endereço. A sessão oferece `ExecutePlan`, análise de schema, sessões isoladas,
configuração ANSI/timezone, consultas SQL e relações nativas comuns. Exemplo de
cliente PySpark:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
```

A implementação do protocolo está em expansão; RPCs de streaming, artefatos,
interrupção e outras relações Connect ainda não estão implementados. Esses
limites retornam erro explícito e não iniciam a JVM.

Análise de planos já oferece schema, `isLocal`, `isStreaming`, versão Spark,
`treeString()`, `explain()` nos modos simple e extended, parsing de DDL e
conversão de schema JSON para DDL, usando os planos e tipos nativos do backend
Rust.

Nos readers CSV e JSON Connect, o motor aplica inferência, multiline para JSON,
opções de formatação CSV e schemas Spark `StructType` em JSON ou DDL, incluindo
tipos aninhados. Parquet e Avro também aceitam schema explícito. Opções não
mapeadas e codificações diferentes de UTF-8 retornam erro explícito.

O alvo de paridade, inventário por função e critérios de execução estão em
[docs/spark-4.3-compatibility.md](docs/spark-4.3-compatibility.md) e nos CSVs
de [`compat/spark-4.3.0`](compat/spark-4.3.0/SOURCES.md).

## Organização

- `crates/engine-core`: plano lógico e execução local Rust.
- `crates/engine-rdd`: transformações e ações RDD Rust locais.
- `crates/engine-sql`: SQL e execução colunar via DataFusion/Arrow.
- `crates/engine-connect`: serviço gRPC Spark Connect 4.3.0 e adaptação SQL/Arrow nativa.
- `crates/engine-spi`: contrato para integrações JVM fora de processo.
- `apps/spark-rust`: binários de demonstração do núcleo, SQL e servidor Connect.
- `proto/spark/connect`: contratos oficiais versionados do Spark Connect.
- `proto/internal`: contrato de transporte do sidecar JVM.
- `plugins/jvm-bridge`: projeto Gradle separado, fora do workspace Cargo.
