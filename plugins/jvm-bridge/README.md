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

O sidecar ainda não fornece Arrow Flight, carregamento dinâmico/isolation de
JARs, limites de memória, health checks ou timeouts. Nada no motor inicia o
plugin automaticamente; a integração cliente Rust ainda será implementada.

## Providers incluídos

- `JavaScalarUdfProvider` (operação `scalar_udf:<fqcn>`): carrega a classe
  por reflexão (classpath do bridge + jars em
  `SPARK_RUST_PLUGIN_CLASSPATH`), instancia via construtor sem argumentos e
  invoca o método `call` (estilo `UDF0`–`UDF3` do Spark) por linha sobre
  lotes Arrow IPC, retornando um lote de uma coluna `output`.
- `samples.AddUDF`: UDF2 de soma usado nos testes.

O roteamento no `BridgeMain` aceita match exato e, para operações
parametrizadas, o provider cujo `operation()` é o prefixo mais longo.

## Build e execução

Requer `SPARK_HOME` apontando para uma distribuição Spark (os jars
`arrow-*`, `spark-sql-api_*`, `netty-*`, `slf4j-*`, `flatbuffers-*` e
`jackson-*` são lidos de `$SPARK_HOME/jars`):

    SPARK_HOME=~/spark-4.3.0-bin-hadoop3 gradle installDist
    SPARK_RUST_PLUGIN_PORT=15053 build/install/jvm-bridge/bin/jvm-bridge

O motor Rust se conecta em `SPARK_RUST_PLUGIN_ADDR`
(padrão `http://127.0.0.1:15053`) somente quando um UDF Java é registrado.
UDFs agregados e UDFs Scala serializados não são suportados.
