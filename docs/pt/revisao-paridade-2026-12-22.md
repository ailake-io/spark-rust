# Levantamento de paridade com Spark 4.3.0 — 2026-12-22

Conferido no código do HEAD `ccee8a5` e com probes contra o Spark 4.3.0 de referência (porta 15003). Substitui a tabela "Gaps por prioridade" de [revisao-paridade-2026-12-21.md](revisao-paridade-2026-12-21.md) onde ela ficou desatualizada.

## Fechado desde a revisão de 2026-12-21 (linhas da tabela antiga obsoletas)

- Erros/serviços Connect: interrupt, CloneSession, FetchErrorDetails e ErrorInfo com errorClass/SQLSTATE implementados.
- K8s de exemplo: PVC `spark-rust-data` e Service `spark-rust-connect` definidos; validado em kind e Docker Compose com a imagem release.
- Saída do cliente após erro: era o `CleanCache` de ML; corrigido.
- Stream-stream join: recusado de forma explícita (antes juntava o stream com ele mesmo).
- SQL: subquery escalar correlacionada não-equi, `LEFT JOIN USING` entre `range()` e escrita ORC de decimal/aninhados batem com o Spark.
- Catálogo: tabelas em object storage (S3), `CREATE TABLE ... LOCATION` externa, funções SQL (`SHOW/DESCRIBE/CREATE/DROP FUNCTION`), `Storage Properties` na ordem do Spark.
- Leitura: CSV nativo em streaming até 2 GiB, column pruning do CSV em DROPMALFORMED/FAILFAST, ordem de linhas de scans sem ORDER BY determinística e igual à do Spark.
- Diferenciais locais com 0 linhas diferentes: cs, ct, fn, sub, mf, tvf, jn, misc, cm, cc, rwo, jk, orcn, sw3, xm, cm (CSV modes). Restos não-bug: `cat` (tabela sobrando na referência), `api` (texto do explain), `ddl` (Created Time; empate de arquivos com nomes UUID), `rd` (número de arquivos de `pq_compress`).

## O que ainda falta (confirmado no código)

| Prioridade | Ponto | Estado atual |
| --- | --- | --- |
| P1 | Streaming: janelas | Só janela tumbling fixa ou groupBy direto do event time com watermark, sink memory. Deslizante, sessão, offset e múltiplas janelas são recusadas (`append_aggregate_watermark`, probe confirmado: Spark aceita janela deslizante). |
| P1 | Streaming: estado | Não incremental: acumula linhas de entrada; sem eviction por chave. |
| P1 | Streaming: stream-stream join | Recusado; falta implementar com estado e watermark por lado. |
| P1 | Streaming: durabilidade | Checkpoint local; sem teste de queda do servidor inteiro, sink durável entre processos e FS remoto. |
| P1 | Cancelamento | `interrupt` não cancela tarefa já rodando no scheduler de cluster. |
| P1 | Failover de escrita | Sem retry nem commit idempotente entre líderes. Failover de leitura só testado com retentativa simples. |
| P2 | Python distribuído | `mapInPandas`/`mapInArrow`/`applyInPandas`/RDD Python rodam em subprocesso no servidor Connect, não nos workers. |
| P2 | ML | 40 `collect().await` em `ml_command.rs`: treino e parte dos transforms coletam no driver. 163 registros `partial_native_rust`. |
| P2 | GraphX | Só execução local. |
| P2 | RDD | Sem `collectWithJobGroup`, `getResourceProfile`, `withResources`; `barrier` só local; 14 auditorias pendentes e 12 com semântica não verificada (Codex na frente RDD). |
| P2 | Lateral correlacionado | Limites: 10 mil linhas à esquerda, 250 mil na saída. |
| P2 | Avro `from_avro` | Só `mode`, `avroSchema` e rebase; demais opções recusadas. |
| P2 | Funções | Diferencial dos exemplos SQL 1309/1340; o resto é não determinístico, ULP de float, avro sem pacote, `try_avg` de intervalo. |
| P3 | JPEG YCCK | Diferença de pixels com tolerância. |
| Plugin JVM (fica para o fim) | Hadoop/Scala | `saveAsHadoopFile`/`saveAsHadoopDataset` e demais `saveAsHadoop*`; invocar função de `CREATE FUNCTION ... AS 'classe'` (precisa de bridge e tipo de retorno); `CREATE TEMPORARY FUNCTION` com classe; listeners/callbacks Scala. |

## Inventários (`compat/spark-4.3.0/*.csv`)

Contagem de status é documental, não percentual de paridade: DataFrame 212 (153 subsets testados, 36 auditoria pendente, 9 cobertura a auditar); RDD 106 (73 testados, 14 pendentes, 12 não verificados, 7 ausentes); ML/Graph 163 parciais; funções SQL 573 e PySpark 568 com evidência mista; 325 providers DataFusion registrados.
