**Português** | [English](../en/legacy-jvm.md)

# Código JVM legado (Java, Scala, JARs)

O motor não tem JVM. Código que só existe como bytecode Java/Scala roda no
**bridge JVM** opcional, um processo separado iniciado no primeiro uso. O
bridge nunca substitui recursos que faltam no motor: ele só executa o código
JVM que você registrar.

## Habilitar o bridge

```bash
cd plugins/jvm-bridge && gradle installDist
export SPARK_RUST_PLUGIN_HOME=$PWD/build/install/jvm-bridge   # no Connect e em cada worker
```

Docker: `WITH_JVM=1 deploy/docker/build.sh` gera a imagem com Java e o bridge.
Num cluster, UDFs Java/Scala vão dentro do plano e rodam no bridge de cada
worker; defina `SPARK_RUST_TOKEN` (ou `SPARK_RUST_CLUSTER_SECRET`) em todos os
nós, pois esses payloads são assinados.

## O que roda

| Caso | Como |
|---|---|
| Classe UDF num JAR (`UDF1`..`UDF22`) pelo PySpark | `spark.addArtifacts("udfs.jar")` + `spark.udf.registerJavaFunction("mask", "com.acme.Mask", StringType())` |
| UDAF por SQL | `CREATE [TEMPORARY] FUNCTION f AS 'com.acme.MinhaUDAF' USING JAR '/opt/u.jar'` (ou `ADD JAR` antes); como o catálogo em memória do Spark, só `UserDefinedAggregateFunction`; outra classe dá `NO_HANDLER_FOR_UDAF` |
| JDBC | `spark.read.jdbc(...)`, `df.write.jdbc(...)`, `format("jdbc")`, `CREATE TEMPORARY VIEW v USING jdbc OPTIONS (...)`, `CREATE TABLE t USING jdbc OPTIONS (...)`; o driver vai em `ADD JAR`, `addArtifacts` ou `SPARK_RUST_PLUGIN_CLASSPATH`. Roda o código JDBC do próprio Spark (dialetos, aspas, tipos, partições) |
| `reflect` / `java_method` / `try_reflect` | qualquer método estático público, como no Spark; sem bridge só `UUID.randomUUID`/`fromString` e `URLDecoder.decode` |
| Fonte `image` | PNG e JPEG (inclusive CMYK/YCCK e progressivo) são decodificados nativamente no motor, byte a byte igual ao ImageIO do Spark 4.3.0; com o bridge, formatos só do ImageIO (e eventuais JPEGs recusados pelo decodificador nativo) usam o `ImageSchema.decode` do Spark |
| Formatos Hadoop do RDD | com `spark_rust_rdd`: `saveAsHadoopFile`, `saveAsNewAPIHadoopFile`, `saveAsSequenceFile`, `saveAs*HadoopDataset`, `hadoopFile`, `newAPIHadoopFile`, `sequenceFile`, `*HadoopRDD`, com as classes Hadoop que o Spark traz |
| `foreachBatch` / `foreach(ForeachWriter)` de cliente Scala/Java | rodam no bridge com o cliente Connect JVM de `SPARK_HOME/jars/connect-repl` (o servidor precisa de `SPARK_HOME`); o lote chega como DataFrame de uma sessão Connect com o motor |
| `ExecuteExternalCommand` (`ExternalCommandRunner`) | roda no bridge via `ExternalCommandProvider`, resolvendo o runner registrado no classpath do bridge e devolvendo o `SqlCommandResult` Arrow IPC (`value: STRING`) como no Spark 4.3.0 |
| `StreamingQueryListener` (Python ou Scala) | roda no cliente, como no Spark 4; não usa o bridge |
| App Java/Scala existente | mesmo código, no cliente JVM do Spark Connect (abaixo) |
| Lambdas Java/Scala definidas na app | `spark.addArtifact("minha-app.jar")` e depois `spark.udf().register(...)` |
| JARs conhecidos de antemão | `SPARK_RUST_PLUGIN_CLASSPATH=/opt/jars/a.jar:/opt/jars/b.jar` |
| Código com `SparkContext` / RDD | o Spark Connect não tem RDD; o módulo `python/spark_rust_rdd.py` oferece a API RDD comum sobre DataFrames (`spark_rust_rdd.install()`) |

## Aplicações Java/Scala

Use o cliente oficial do Spark Connect (`org.apache.spark:spark-connect-client-jvm_2.13:4.x`):

```java
SparkSession spark = org.apache.spark.sql.connect.SparkSession.builder()
    .remote("sc://master:15002/;token=...").getOrCreate();
spark.addArtifact("minha-app.jar");   // classes das lambdas abaixo
spark.udf().register("tag", (UDF1<Long, String>) v -> "v" + v, DataTypes.StringType);
spark.udf().registerJava("mask", "com.acme.Mask", DataTypes.StringType);
spark.sql("SELECT tag(id), mask('4111111111111111') FROM range(3)").show();
```

Rode a JVM com `--add-opens=java.base/java.nio=ALL-UNNAMED` (exigido pelo
Arrow, como no Apache Spark).

Testado: SQL, `groupBy`/`agg`, joins, UDFs lambda e UDFs de JAR, localmente e
num cluster Docker com dois workers.

## Segurança

O bridge executa código do usuário, então:

- escuta só em `127.0.0.1` (mude com `SPARK_RUST_PLUGIN_BIND`) e sai junto com o motor que o iniciou;
- o token `SPARK_RUST_PLUGIN_TOKEN` nunca trafega: o bridge prova que o tem (HMAC sobre um nonce do motor) antes de receber dados, e cada chamada leva um HMAC de uso único sobre a operação e o conteúdo. O motor gera um token por processo para o bridge que inicia; ao rodar o bridge à mão, defina o mesmo token nos dois;
- sessões restritas nunca chamam `reflect`, JDBC, formatos Hadoop nem callbacks Scala;
- classes enviadas por `addArtifact` (as do REPL Scala) ficam por sessão e só os callbacks daquela sessão as carregam.

## JARs enviados

`addArtifacts`/`addArtifact` guardam os JARs em `SPARK_RUST_ARTIFACT_DIR`
(padrão: um diretório privado `spark-rust-artifacts-<uid>`; no Docker, um
volume compartilhado para os workers enxergarem). O bridge recarrega o class
loader quando aparece um JAR novo. Um bridge atende o servidor Connect
inteiro, então os JARs enviados ficam visíveis a todas as sessões dele; use um
servidor Connect por tenant quando as sessões não puderem compartilhar código.
