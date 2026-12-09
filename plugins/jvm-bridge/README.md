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
