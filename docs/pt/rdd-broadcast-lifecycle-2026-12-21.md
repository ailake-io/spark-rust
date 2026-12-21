# Broadcast no shim RDD: snapshot e ciclo de vida — 2026-12-21

O shim Python armazenava diretamente o objeto recebido em `Broadcast.value`; `destroy` era um alias do método `unpersist`, ambos sem efeito. Isso permitia que alterações no objeto original ou na cópia do driver mudassem os valores enviados a novas tarefas. Também permitia reutilizar um broadcast destruído e chamar operações exclusivas do driver dentro de callbacks.

## Correção

A criação agora serializa um snapshot com pickle padrão, como o Spark Python. O driver carrega uma cópia desse snapshot de forma preguiçosa, mantendo a identidade da cópia em leituras posteriores. As closures transportam o snapshot original, mesmo se o usuário modificar a cópia carregada no driver. A propriedade `value` não pode ser atribuída diretamente.

`unpersist` mantém o broadcast válido para reenvio. Como este backend transporta o valor na closure e não possui um serviço compartilhado de cache de broadcasts nos executores, não há cópias remotas a remover ou confirmação distribuída para aguardar. O parâmetro blocking é aceito, sem prometer sincronização distribuída.

`destroy` libera o snapshot do driver e impede novas serializações e operações de ciclo de vida. Uma cópia já carregada em `value` no driver continua acessível, como observado no Spark clássico; uma leitura que ainda não carregou o valor falha com FileNotFoundError. Cópias recebidas pelo worker rejeitam unpersist/destroy/serialização com a condição Spark `INVALID_BROADCAST_OPERATION`.

## Testes e resultados

- Cinco testes locais passaram no Docker, cobrindo snapshot, cache do driver, transporte, propriedade somente de leitura, unpersist, destroy, operações de worker e rejeição de valores que pickle padrão não consegue serializar.
- O teste diferencial usou Spark4.3.0 local[2] em Docker e o servidor Rust em porta própria15039. O baseline nativo anterior à correção divergiu em12 dos14 campos comparados.
- Após a correção, os14 campos de valores/aceitação de operações coincidiram com Spark, normalizando somente a classe das exceções das operações de driver destruído.
- Caso principal: origem começa com `[1]`; alterar origem para `[1,2]` não muda o snapshot `[1]`; alterar a cópia do driver para `[1,3]` não muda os workers, que continuam recebendo `[1]`, inclusive após unpersist.
- As ações com um RDD planejado antes do destroy e com um RDD criado depois dele foram rejeitadas em ambos os motores. Não foi executado cluster com múltiplos executores ou teste geral do projeto nesta entrega.

Arquivos permanentes: `python/test_spark_rust_rdd_broadcast.py` e `python/test_spark_rust_rdd_broadcast_unit.py`. Evidências em `target/project_audit/2026-12-21-broadcast-lifecycle/`: `classic-results.json`, `native-baseline.json`, `native-results.json`, logs e `final-summary.json`.

O ambiente exigiu `localhost` no URI autenticado para as credenciais locais gRPC do cliente; o primeiro URI por127.0.0.1 selecionava TLS. O worker usa Python3.12, pandas2.3.3, PyArrow23.0.1 e cloudpickle3.1.2, com SPARK_HOME apontando para a mesma distribuição Spark4.3.0 do cliente. Tentativas iniciais com Py4J ausente ou SPARK_HOME antigo foram preservadas e não contabilizadas como validação funcional. O backend nativo foi mantido no mesmo processo durante as execuções completas de baseline e correção; não houve build Rust pelo Codex.

## Limites restantes

Não há serviço de broadcast compartilhado/distribuído, eviction por executor, replicação ou recuperação de registro em troca de líder. O snapshot continua sendo transportado nas closures. Não há interoperabilidade com IDs de broadcast da JVM ou certificação de transporte criptografado equivalente ao mecanismo do Spark.

As exceções de operações de driver após destroy não são idênticas: Spark clássico usa Py4JJavaError; o shim retorna PicklingError ao serializar uma ação ou PySparkRuntimeError em operações diretas inválidas. Mensagens e SQLSTATE desse caminho não estão certificados. Isso é paridade local do comportamento testado, não fechamento completo da frente de broadcast distribuído.

O docstring do shim foi corrigido: os callbacks Python atuais são locais no serviço nativo; as ressalvas antigas sobre perda total de deltas em toDF/saveAsTextFile/cartesian foram atualizadas conforme as entregas anteriores. Os arquivos Rust em alteração pelo Claude não foram modificados por esta tarefa.
