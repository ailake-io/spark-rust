# JVM Bridge

Projeto Gradle opcional e separado do workspace Rust. Ele inicia um servidor
gRPC na porta `15053` (configurável por `SPARK_RUST_PLUGIN_PORT`), implementa
`Describe`/`Invoke` do contrato e registra `OperationProvider`s encontrados
com `ServiceLoader`. Assim, falhas ou encerramento da JVM ficam fora do processo
do motor.

Este sidecar existe apenas para código que precisa executar em Java/Scala ou
depender de JARs sem substituto nativo. Recursos que podem rodar em Rust devem
ser implementados no motor, sem fallback automático para a JVM.

O contrato está em `../../proto/internal/plugin.proto`; os handlers recebem e
retornam bytes Arrow IPC. Para executar: `gradle run` neste diretório. Um
handler deve ser empacotado no classpath e registrado em
`META-INF/services/org.spark.rust.bridge.OperationProvider`.

O motor inicia o bridge no primeiro uso quando `SPARK_RUST_PLUGIN_HOME`
aponta para a instalação (`bin/jvm-bridge`) e passa a ele a porta, o token,
o PID do motor (o bridge sai junto), a pasta de artefatos e o cliente
Connect JVM de `SPARK_HOME/jars/connect-repl`. Chamadas expiram em
`SPARK_RUST_PLUGIN_TIMEOUT_SECONDS` (padrão 300). Sem Arrow Flight: os lotes
vão inteiros em cada chamada.

## Providers incluídos

- `JavaScalarUdfProvider` (operação `scalar_udf:<fqcn>`): carrega a classe
  por reflexão (classpath do bridge + jars em
  `SPARK_RUST_PLUGIN_CLASSPATH`), instancia via construtor sem argumentos e
  invoca o método `call` (estilo `UDF0`–`UDF3` do Spark) por linha sobre
  lotes Arrow IPC, retornando um lote de uma coluna `output`.
- `JavaAggregateUdfProvider` (operação `aggregate_udf:<fqcn>`): UDAFs do
  Spark (`UserDefinedAggregateFunction`, zero/reduce/merge/evaluate —
  com initialize/update aceitos como fallback) replayed sobre o lote
  Arrow recebido; o motor acumula as linhas do grupo no cliente e envia
  tudo de uma vez. Buffer via `MutableBuffer` (implementação própria de
  `MutableAggregationBuffer`).
- `ScalaUdfProvider` (operação `scala_udf:`): desserializa o payload
  `ScalarScalaUDF` (Kryo do Spark primeiro, Java serialization como
  fallback) via `aux_payload` do contrato e invoca `eval(InternalRow)`
  por linha. Classes da aplicação do usuário devem estar em
  `SPARK_RUST_PLUGIN_CLASSPATH`.
- `FunctionClassProvider` (operação `function_class:<fqcn>`): diz ao motor
  o que `CREATE [TEMPORARY] FUNCTION ... AS 'classe'` faz com a classe, como
  o catálogo em memória do Spark: `missing` (CANNOT_LOAD_FUNCTION_CLASS),
  `udaf\t<tipo SQL>` para `UserDefinedAggregateFunction` (o motor registra a
  função e a roda por `aggregate_udf:`) ou `other` (NO_HANDLER_FOR_UDAF).
  Os jars de `USING JAR` e de `ADD JAR` são copiados para
  `SPARK_RUST_PLUGIN_JAR_DIR` e entram no classpath do bridge.
- `JdbcBridgeProvider` (operações `jdbc_read:`/`jdbc_write:`): roda o
  código JDBC do Spark 4.3 (`JDBCOptions`, `JDBCRelation` — schema,
  `customSchema` e partições —, `JdbcUtils` — create/insert/truncate/drop —
  e `JdbcDialects`), com um `TaskContext` vazio para as métricas; erros
  voltam como a exceção do Spark. `schemaOnly` devolve só o schema (tabelas
  `USING jdbc`).
- `ReflectProvider` (operação `reflect:`): `reflect`/`java_method`/
  `try_reflect` como o `CallMethodViaReflection` do Spark (método estático
  público, `isAssignableFrom` sobre o mapeamento de tipos do Spark, uma
  chamada por linha); `class_missing`/`method_missing` viram os erros de
  análise no motor.
- `ImageDecodeProvider` (operação `image_decode:`): `ImageSchema.decode` do
  Spark para a fonte `image`, com limite de tamanho pelo cabeçalho do ImageIO
  e `OutOfMemoryError` virando linha inválida.
- `HadoopProvider` (operações `hadoop_write:`/`hadoop_read:`): formatos
  Hadoop do RDD (API antiga e nova), com as conversões Java↔Writable do
  PySpark ou os `Converter` informados, `FileOutputCommitter` v1 e job
  abortado em falha.
- `ScalaForeachProvider` (operações `scala_foreach_batch:`/
  `scala_foreach_writer:`): `foreachBatch`/`ForeachWriter` de clientes
  Connect JVM, num class loader isolado (child-first) do cliente Connect JVM,
  com as classes enviadas pela sessão; o lote vira DataFrame de uma sessão
  Connect nova com o motor, fechada depois da chamada.
- `samples.AddUDF`: UDF2 de soma usado nos testes.
- `samples.SumLongUDAF`: UDAF de soma de longs usado nos testes.

O classpath de runtime do bridge inclui todos os jars de
`$SPARK_HOME/jars` (necessários para Kryo/SparkConf, p. ex. na
desserialização de payloads Scala). Em JVMs recentes, rode o bridge com
os `--add-opens` usuais do Spark (java.base/java.nio, java.lang.invoke,
etc.) para o Kryo conseguir acessar campos internos.

O roteamento no `BridgeMain` aceita match exato e, para operações
parametrizadas, o provider cujo `operation()` é o prefixo mais longo.

## Segurança

O bridge executa código do usuário (`reflect`, UDFs Java/Scala, drivers
JDBC). Ele escuta só em `127.0.0.1` (mude com `SPARK_RUST_PLUGIN_BIND`) e
recusa (`UNAUTHENTICATED`) toda chamada sem prova do token
`SPARK_RUST_PLUGIN_TOKEN`: o token nunca trafega; o motor manda um nonce
novo e `HMAC(token, "engine|" + nonce)` (nonce repetido é recusado) e, em
cada conexão, só envia dados depois que o bridge responde ao `Describe` com
`HMAC(token, "bridge|" + nonce)`. O motor gera
um token aleatório por processo e o passa ao bridge que inicia; ao rodar o
bridge à mão, defina o mesmo `SPARK_RUST_PLUGIN_TOKEN` nos dois. Sessões
restritas nunca chamam `reflect`, JDBC, formatos Hadoop nem callbacks Scala.
As classes enviadas por `addArtifact` ficam em
`<artifacts>/sessions/<id>/classes` e o bridge só aceita uma pasta desse
formato sob `SPARK_RUST_PLUGIN_ARTIFACT_ROOT`.

## Build e execução

Requer `SPARK_HOME` apontando para uma distribuição Spark (os jars
`arrow-*`, `spark-sql-api_*`, `netty-*`, `slf4j-*`, `flatbuffers-*` e
`jackson-*` são lidos de `$SPARK_HOME/jars`):

    SPARK_HOME=~/spark-4.3.0-bin-hadoop3 gradle installDist
    SPARK_RUST_PLUGIN_PORT=15053 build/install/jvm-bridge/bin/jvm-bridge

O motor Rust se conecta em `SPARK_RUST_PLUGIN_ADDR`
(padrão `http://127.0.0.1:15053`) só quando algo precisa da JVM.

Sem os plugins do Gradle em cache (máquina offline), dá para recompilar só
as classes do bridge contra os jars já instalados e atualizar o jar:

    javac --release 17 -d /tmp/bridge -cp "build/install/jvm-bridge/lib/*" \
        src/main/java/org/spark/rust/bridge/*.java src/main/java/org/spark/rust/bridge/samples/*.java
    cp -r src/main/resources/META-INF /tmp/bridge/
    (cd /tmp/bridge && jar uf "$OLDPWD/build/install/jvm-bridge/lib/jvm-bridge-0.1.0.jar" org META-INF)
