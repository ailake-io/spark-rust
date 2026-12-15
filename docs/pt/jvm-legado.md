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
| App Java/Scala existente | mesmo código, no cliente JVM do Spark Connect (abaixo) |
| Lambdas Java/Scala definidas na app | `spark.addArtifact("minha-app.jar")` e depois `spark.udf().register(...)` |
| JARs conhecidos de antemão | `SPARK_RUST_PLUGIN_CLASSPATH=/opt/jars/a.jar:/opt/jars/b.jar` |
| Código com `SparkContext` / RDD | **não suportado**, no Spark Connect assim como no Apache Spark: porte para DataFrames |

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

## JARs enviados

`addArtifacts`/`addArtifact` guardam os JARs em `SPARK_RUST_ARTIFACT_DIR`
(padrão: um diretório privado `spark-rust-artifacts-<uid>`; no Docker, um
volume compartilhado para os workers enxergarem). O bridge recarrega o class
loader quando aparece um JAR novo. Um bridge atende o servidor Connect
inteiro, então os JARs enviados ficam visíveis a todas as sessões dele; use um
servidor Connect por tenant quando as sessões não puderem compartilhar código.
