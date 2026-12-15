**Português** | [English](../en/architecture.md)

# Arquitetura

```
 clientes PySpark / Scala / Java ──────Spark Connect (gRPC, Arrow)──► connect
                                                                         │
                                  modo local: executa o plano sozinho    │ modo cluster
                                                                         ▼
                            master (scheduler + UI + APIs da plataforma) ──► workers
                                                                     shuffle via Arrow Flight
 opcionais, fora do processo:  bridge JVM (UDFs Java/Scala, JARs)   workers Python (UDFs)   duckdb (DuckLake)
```

## Regra: onde cada recurso fica

1. Se pode ser feito com protocolos abertos, formatos documentados ou código
   nativo, pertence ao motor Rust: SQL, funções, conectores, otimizador,
   execução, streaming e o protocolo Connect.
2. Só código que existe apenas como bytecode Java/Scala ou `.jar` roda no
   bridge JVM, um processo separado acessado por gRPC.
3. Recurso que falta em Rust nunca é repassado à JVM: falha com erro explícito
   até ser implementado nativamente.

## Crates

| Crate | Papel |
|---|---|
| `engine-sql` | Spark SQL sobre DataFusion/Arrow: dialeto Spark, tipos, funções, regras de nomes, leitura/escrita, Delta, object storage |
| `engine-connect` | servidor Spark Connect 4.3.0: planos, comandos, artefatos, plugins Python/JVM/DuckDB, comandos de ML |
| `engine-cluster` | execução distribuída sobre Ballista: master, workers, codecs de plano |
| `engine-platform` | Unity Catalog, pipelines declarativos, jobs, ingestão, UI web e APIs REST |
| `engine-ml`, `engine-graph` | algoritmos nativos do MLlib e processamento de grafos |
| `engine-core`, `engine-rdd` | núcleo local de plano/execução e API RDD em Rust |
| `engine-spi` | contrato para plugins fora do processo |
| `apps/spark-rust` | binários: `connect`, `master`, `worker`, `sql` |
| `plugins/jvm-bridge` | o bridge JVM (projeto Gradle, fora do workspace Cargo) |

## Caminho de uma consulta

1. O cliente envia um plano Spark Connect (relações e expressões em
   protobuf) ou texto SQL.
2. O `engine-connect` transforma isso num plano lógico DataFusion. O texto SQL
   passa antes pelas reescritas do Spark (dialeto, tipos de literais, nomes de
   saída, geradores, `range`, ...).
3. Regras de análise do Spark acertam tipos e semântica (divisão ANSI,
   promoção de decimais, casts, ...); o DataFusion otimiza.
4. No modo local, a execução acontece no processo do Connect. No modo cluster,
   o plano vai ao master, que o divide em estágios para os workers; tabelas que
   só existem no driver viajam como dados Arrow e UDFs Java/Scala como payloads
   assinados.
5. Os resultados voltam como batches Arrow com os nomes e tipos de coluna do
   Spark.
