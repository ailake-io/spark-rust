# Auditoria rigorosa de implementação e gaps — 2026-12-17

## Critério e alcance

Inspeção do checkout com alterações locais, das seis planilhas em `compat/spark-4.3.0`, do relatório funcional, do COORDINATION, dos caminhos produtivos e das asserções dos testes. Não representa uma execução de todas as funcionalidades. Os 1.927 registros inventariados incluem superfícies sobrepostas e providers; não são 1.927 funcionalidades independentes. A existência de código, o registro de teste passado e a paridade completa com Spark são níveis distintos de evidência.

Nesta rodada só foram reexecutados três testes YCCK em Docker, usando o executável de teste já compilado disponível no target; não houve recompilação desses testes. O binário foi compilado antes desta inspeção. A tentativa inicial montou o projeto em outro caminho e falhou por não encontrar fixtures com paths absolutos compilados; repetida com o caminho original, passou 3/3. Nenhuma falha de funcionalidade deve ser inferida da montagem inicial. O E2E MinMax e build citados abaixo são da rodada imediatamente anterior, não foram repetidos aqui.

## Resultado verificável

| Área / ponto | O que existe | O que falta ou permanece limitado | Evidência / grau de conclusão |
|---|---|---|---|
| SQL builtin | 573 assinaturas no CSV, diversos providers e implementações Rust | Exemplos auditados não cobrem todos os argumentos, coerções, ANSI, timezone, nullability e particionamento | CSV e histórico diferencial; sem nova auditoria diferencial nesta rodada |
| PySpark functions | 568 registros | Teste SQL não certifica serialização/execução pelo cliente PySpark; há wrappers e frontend sem teste próprio | Os próprios status distinguem `sql_verified`, `frontend_unverified` e `e2e_verified` |
| Providers DataFusion | 325 registros | Registro da função não prova semântica Spark | CSV declara apenas registered_by_* |
| DataFrame API | 212 registros, 151 declarados partial_native_tested_subset | 37 partial_native_audit_pending, 9 coverage_audit_required e outros subconjuntos; não há certificação integral | CSV corrigido estruturalmente; status declarados, não revalidados individualmente |
| RDD cache/persist | Delegam ao cache Arrow Connect; suporta memória e disco local | Off-heap/replicação !=1 recusados; não equivale ao BlockManager distribuído Spark | python/spark_rust_rdd.py:605–625 e testes de cache/disco; implementado com limites |
| RDD getNumPartitions | Metadados conhecidos e AnalyzePlan privado do servidor | Servidor sem extensão/plano sem metadados gera erro explícito; extensão não é contrato Spark padrão | python/spark_rust_rdd.py:976; implementado, não fixo em 1 |
| RDD mapPartitionsWithIndex | ID fornecido pelo executor no ambiente do callback | Semântica depende da materialização e IDs do executor Rust; não prova equivalência de todos os shuffles Spark | python/spark_rust_rdd.py:534 e testes de partições |
| RDD zipWithIndex | Conta por partição, coleta contadores e aplica prefixos nos workers | Duas passagens exigem conteúdo/ordem consistentes; fontes não determinísticas precisam cache/checkpoint | python/spark_rust_rdd.py:764; não coleta todos os valores no driver |
| RDD checkpoint | checkpoint/localCheckpoint lazy, status e reconstrução da linhagem | Durável em storage local do servidor; não é checkpoint distribuído remoto genérico Spark | python/spark_rust_rdd.py:469 e testes checkpoint/lineage |
| RDD accumulators | Updates transportados nos dados e aplicados por certas actions | take/first/isEmpty/toDF/saveAsTextFile não aplicam updates; cartesian perde updates anteriores | Limite explícito no cabeçalho python/spark_rust_rdd.py:46–49; gap real omitido no resumo anterior |
| RDD broadcast | Closure transporta o valor | Broadcast.unpersist é pass e destroy é alias; não há ciclo de distribuição/remoção Spark | python/spark_rust_rdd.py:429–438; gap real |
| RDD Hadoop | Não há runtime genérico OutputFormat/Writable/filesystem Hadoop | Somente avaliar pelo plugin JVM, conforme arquitetura autorizada | Quatro saveAsHadoop* ausentes no CSV; fora do motor Rust |
| RDD resource profiles/job groups | CSV marca getResourceProfile/withResources/collectWithJobGroup ausentes | Integração scheduler/perfis/cancelamento correspondente | Sem teste dinâmico nesta rodada; ausência declarada e interrupt explicitamente recusado no server |
| Streaming checkpoint | JSON versionado, offsets/estado, lock, restore, fsync/rename | Somente local; recuperação geral sob morte real de processo e outras fontes não certificada pelo teste entre sessões | streaming.rs:187,279,3255; teste de novas sessões não é prova de kill/restart do serviço |
| Streaming commits | Append local idempotente no subconjunto; partições Parquet/CSV/JSON | Object-store/tabelas/foreach/console/complete/update sem contrato geral transacional | streaming.rs checkpoint_tests e writers locais; suporte parcial |
| Streaming Scala/listeners | Runtime Connect Rust não hospeda API Scala | Ponte pelo plugin JVM se ele expuser essa API; implementação não demonstrada | Gap arquitetural/API, não corrigido por checkpoint |
| Failover leitura | Buffer privado até 8 MiB permite reenviar antes de expor output | Após entregar output não existe cursor/retomada; retry reexecuta o plano | vendor/ballista-core/src/execution_plans/distributed_query.rs:453–551; teste injeta falha sintética, não é prova de eleição HA real |
| Failover escrita | Escritas excluídas do retry | Deduplicação durável de submissão e commit idempotente/transacional | DistributedQueryExec chama failover_stream com !writes_data; gap real |
| Connect lateral correlacionado | Vincula plan_id e executa lado direito por linha | Local; limites 10.000 entradas, 250.000 saídas, 256 MiB de output; sem subqueries correlacionadas aninhadas | engine-connect/src/lib.rs:11288–11755; testes de subset, não paridade/distribuição |
| Connect canonicalização | Range/Project/Filter/Join e expressões determinísticas whitelist | Árvores/fontes/expressões fora do subset; hash numérico diferente de Catalyst | same_semantics testes existentes; paridade parcial |
| Connect serviços | Servidor funcional | interrupt, session cloning, error detail lookup, compressed plans explicitamente não implementados | engine-connect/src/server.rs:1020,1662,1756,1775; gaps reais adicionais |
| ML fit distribuído | StringIndexer, CountVectorizer, IDF, MaxAbs, MinMax, StandardScaler, QuantileDiscretizer e OneHot têm caminhos agregados | Alguns tipos/volumes caem no fallback local; outros estimadores coletam dataset | ml_command.rs:2115–2272; não confundir fit distribuído com todos os caminhos distribuídos |
| QuantileDiscretizer fit | GK no plano distribuído | >1 milhão de valores válidos ou >100 mil buckets usa fitter local | ml_command.rs:1870–1905; gap de escala concreto |
| ML transform distribuído | Bucketizer, IndexToString, Binarizer escalar, Tokenizer, RegexTokenizer, StopWordsRemover, NGram; ObjectRef StringIndexer, OneHot, MaxAbs, MinMax | Metadata/AttributeGroup/erros e persistência completa ainda parciais | Dispatch antes do collect em ml_command.rs:3181–3295; evidências E2E por entrega |
| ML transform ainda no driver | Caminho genérico depois de query.collect | StandardScaler, IDF, CountVectorizer e demais modelos sem dispatch antecipado; Binarizer VectorUDT também permanece genérico | ml_command.rs:3295; gap real, mesmo quando o fit já é distribuído |
| ML treinamento restante | Vários classificadores/regressores/clustering têm integração Connect e core Rust | Treino local/driver, paridade de parâmetros/numérica, persistência e escalabilidade | execute_ml_fit fallback query.collect; “sem integração Connect” é falso para vários registros |
| OneHotEncoder | Multi-coluna, fit/transform distribuídos; Write/Read Connect e leitura classic documentados | AttributeGroup e erros exatos | Evidência anterior target/project_audit/2026-12-17-one-hot-connect; não é gap de multi-coluna atual |
| MinMaxScaler | Fit agregado, Transform UDF no worker; E2E 12 mil vetores/8 partições/2 workers passou | Metadata e persistência completa; corpus restrito de parâmetros/NaN/dimensões | Evidência anterior target/project_audit/2026-12-17-minmax-transform; não generalizar o E2E a todos os casos |
| GraphX | Algoritmos/operadores locais e persistência própria Rust | RDD distribuído, partitioners, scheduling/mensagens e paridade GraphX | engine-graph/src/lib.rs; gap real de runtime, não ausência geral dos algoritmos |
| Avro | mode, avroSchema, datetimeRebaseMode | Stable union IDs, recursive depth, positional matching não implementados nas UDFs | spark_avro.rs:634–650 rejeita outras opções; não inclui avaliação geral do reader/writer de arquivo |
| Protobuf | Várias opções, wrappers, Any por descriptor fornecido | Registry externo ausente; opções de to_protobuf ignoradas no caminho atual | spark_protobuf.rs:972–1054 e 1822–1824; nem toda opção ignorada implica divergência Spark, precisa probe por opção |
| YCCK | Decodifica e passa testes com tolerância | Igualdade pixel a pixel falha no fixture existente: mediana 1, p95 10, máximo 22 | 3/3 testes repetidos em Docker; smoke.rs:3853–3914 aceita p95 até 25 no fixture completo |
| Release/Docker/K8s | Auditoria anterior registrou sucesso e correções de deploy | Release/install/deploy do checkout após últimas mudanças ML ainda não revalidados | docs/pt/auditoria-release-deploy-2026-12-16.md; sucesso histórico não certifica artefato atual |

## Confiabilidade dos documentos e das contagens

- 143 linhas ML/Graph marcadas `partial_native_rust`: cobertura parcial declarada, sem numerador de funcionalidades completamente compatíveis. Há contradições textuais: a linha Estimator.fit enumera integração Connect de muitos modelos e suas variantes, enquanto linhas individuais de KMeans/NaiveBayes/Normalizer e Transformer.transform ainda dizem que a integração falta. Não usar essas frases como prova de ausência. Nem toda linha foi retestada ou corrigida semanticamente nesta revisão.
- Um registro DataFrameWriterV2.overwrite tinha 17 campos em vez de 8 por vírgulas sem aspas. Corrigido para 8 preservando a nota inteira. Todos os seis CSVs agora têm largura consistente. Inventário por registro exportado em target/project_audit/2026-12-17-rigorous-review/inventory.csv; o CSV exportado preserva os status declarados e não os transforma em certificação independente.
- A bateria geral registrada tem 454/454 alvos e 1.194 casos após repetir 19 casos Python com dependências corretas. É de 2026-12-16, anterior a várias mudanças de 2026-12-17. Nove alvos de doctest passaram com zero doctests definidos. Não declarar “checkout atual todo verde” com esse resultado.
- Números da auditoria SQL descrevem exemplos específicos. Função com exemplo compatível pode ter overload ou casos de erro divergentes; PySpark frontend e execução distribuída exigem validação própria.
- Correção da resposta/revisão anterior: os testes YCCK calculam diferenças por canal, mas não exigem igualdade byte a byte. A afirmação anterior foi incorreta e foi corrigida no relatório funcional. A distribuição do ajuste StandardScaler também não implica distribuição do Transform.

## Prioridades e validação ainda necessária

1. **P1 — dados e recuperação:** accumulator updates perdidos, contrato de cache/checkpoint e IDs sob shuffle; streaming por kill/restart de processo real, fontes além de arquivos e falhas nos pontos de commit; failover HA com eleição real, streams maiores que 8 MiB e escritas idempotentes.
2. **P1 — escala do motor:** remover coleta de linhas no Transform StandardScaler/IDF/CountVectorizer e outros caminhos; treino ML ainda local; GraphX distribuído. Diferenciar parâmetros/tipos com fallback e testar volume superior aos limites atuais.
3. **P2 — API Connect e semântica:** cancelamento/interrupt e recursos de sessão, lateral distribuído/mais expressões, canonicalização e metadata nominal/VectorUDT dos modelos. Comparar resultados e classes de erro com Spark para cada subset.
4. **P2 — formatos:** opções Avro ausentes, Protobuf por opção e corpus YCCK com pixel exato quando exigido. Protobuf Any sem descriptor precisa contrato nativo/plugin definido.
5. **P1 antes de entrega final:** repetir bateria geral no checkout final, com snapshot de fontes; depois release/install/Docker/K8s e relatório consolidado. Só então limpeza de caches e commit conforme solicitação anterior. Os testes atuais não cobrem automaticamente todas as linhas de compatibilidade.

Nenhuma implementação produtiva foi alterada nesta rodada. Foram atualizados documentos e corrigida uma linha CSV. Não há base para declarar paridade total com Spark 4.3.0 nem para dar porcentagem única confiável de conclusão do projeto.

## Atualização posterior à inspeção — entrega42

StandardScalerModel Transform ganhou execução por UDF Rust nos workers e saiu do fallback de coleta de linhas. Teste integrado recompilado e repetição Docker passaram; build connect/master/worker passou; E2E classic/Connect em2 workers/8 partições comparou as quatro combinações withMean/withStd, representação dense/sparse, feature constante e erro null. O fit recebeu12.000 vetores; a comparação de saídas usou4 IDs por configuração. Os registros da tabela acima descrevem o estado anterior a essa entrega especificamente para StandardScaler. IDF/CountVectorizer e demais modelos sem dispatch seguem com coleta. Valores não finitos/metadata/persistência continuam parciais. Detalhes: auditoria-funcional-2026-12-16.md, entrega30; evidência target/project_audit/2026-12-17-standard-transform/.

## Atualização posterior — entrega43

IDFModel Transform também passou a usar UDF Rust nos workers antes da coleta de input. Focal Connect1/1 e core3/3 passaram, repetidos Docker; build e E2E de dois workers passaram. Spark classic revelou que checagem estrita de dimensão era incompatível: agora valida somente coordenadas visitadas (dense menor e sparse de tamanho maior com índices válidos aceitos). A tabela anterior permanece histórica para IDF; CountVectorizer e outros modelos sem dispatch antecipado continuam locais. Evidência target/project_audit/2026-12-17-idf-transform/; escopo/amostras em auditoria funcional entrega31.

## Atualização posterior — entrega44

CountVectorizerModel Transform saiu do fallback de coleta de input e agora executa UDF nos workers. Core3/3 e Connect1/1 recompilados e repetidos Docker passaram; build e E2E passaram. Classic/Connect verificaram oito combinações minTF/binary em seis documentos de borda; Transform adicional das12.000 linhas verificou todas as saídas e a UI confirmou stage8/8 com dois workers. HashingTF e outros transformers sem dispatch antecipado continuam locais. Metadata/persistência completas continuam parciais. Evidência target/project_audit/2026-12-17-count-vectorizer-transform/; detalhes na auditoria funcional entrega32. As tabelas anteriores são históricas para StandardScaler, IDF e CountVectorizer após as entregas42–44.

## Atualização posterior — entrega45

HashingTF Transform agora executa UDF nos workers antes da coleta de input, preservando tipos primitivos e null token, com saída sparse (o caminho anterior extraía strings e reconstruía dense no driver). Connect focal1/1 recompilado e Docker1/1 passaram; fixture/persistência core Docker1/1 com binário existente passou. Build e E2E classic4.3/Connect passaram 18 configurações e Transform de12.000 linhas com todas as saídas verificadas e execução multi-task em2 workers. Metadata/persistência completa/erros e tipos complexos/decimal/date continuam fora do escopo validado. Evidência target/project_audit/2026-12-17-hashing-tf-transform/; detalhes na auditoria funcional entrega33. Normalizer permanece no caminho genérico local.

## Atualização posterior — entrega46

Normalizer Transform passou à UDF Rust nos workers antes da coleta de input, com preservação dense/sparse e pInf. Connect focal recompilado1/1 e Docker1/1 passaram; core inalterado, dois testes existentes repetidos Docker2/2. Build e E2E classic/Connect passaram p1/2/3.5/Inf ×11 vetores (incluindo zero/vazio,NaN/Inf,extremos) e Transform adicional de12.000 linhas com todas as saídas verificadas. Dois workers e stage multi-task confirmados. Metadata/persistência/erros exatos continuam parciais; ElementwiseProduct segue no genérico local. Evidência target/project_audit/2026-12-17-normalizer-transform/; detalhes/tolerâncias na auditoria funcional entrega34.

## Atualização posterior — entrega47

ElementwiseProduct Transform passou a UDF Rust nos workers antes da coleta de input. Corrigida também leitura scalingVec: PySpark envia literal VectorUDT dense/sparse, que o antigo parser de arrays não aceitava. Transporte interno em bits IEEE mantém pesos especiais sem perda por JSON. Connect focal recompilado1/1 e Docker1/1 passaram; persistência core Docker1/1 com executável existente, core inalterado. Build e E2E classic/Connect passaram cinco escalas ×oito inputs, quatro negativos e Transform de12.000 linhas com todas as saídas verificadas, dois workers e stage multi-task. Metadata/persistência/erros exatos seguem parciais; DCT continua local. Detalhes/corpus em auditoria funcional entrega35 e target/project_audit/2026-12-17-elementwise-transform/.

## Atualização posterior — entrega48

DCT Transform passou à UDF Rust nos workers antes da coleta de input. A validação encontrou e corrigiu divergência forwardInf n4 por fatoração genérica de quatro pontos com ordem aritmética compatível. Regressão core1/1, Connect1/1 e persistência/fixtures stateless1/1 foram recompilados e repetidos em Docker. Build final passou; classic/Connect compararam60 casos (incluindo12 probes não finitos n4), e E2E conferiu12.000 forward +12.000 inverse com stages8/8 e dois workers. O gap registrado inicialmente está corrigido: known-gaps.json final vazio. Permanecem O(n²) nos outros tamanhos, paridade numérica fora do corpus, metadata/persistência/erros completos; PolynomialExpansion segue no genérico local. Evidência e tolerâncias: auditoria funcional entrega36 e target/project_audit/2026-12-17-dct-transform/.

## Atualização posterior — entrega49

PolynomialExpansion Transform passou a UDF Rust nos workers antes da coleta de input. Corrigida também validação do grau negativo, que antes podia virar default2. Core e Connect recompilados passaram1/1 cada e repetidos Docker; build e E2E classic/Connect passaram80 casos (graus1–5 ×16vetores), cinco negativos e12.000 saídas com todas verificadas,2workers e stage8/8. Metadata/AttributeGroup,persistência e erros completos continuam pendentes; VectorSlicer permanece no genérico local. Core produtivo preservado; adicionada regressão de ordem/sparse/limite. Evidência target/project_audit/2026-12-17-polynomial-transform/ e auditoria funcional entrega37.

## Atualização posterior — entrega50 (2026-12-18)

VectorSlicer Transform passou aos workers, incluindo seleção por nomes em metadata padrão e metadata de saída numeric/binary/nominal. Corrigidos sparse slice com zeros armazenados e perda de metadata JSON na entrada LocalRelation. Core1/1 e Connect2/2 recompilados passaram, repetidos Docker; build final passou. Classic/Connect coincidiram64 casos, metadata e dez negativos;12.000 saídas verificadas em2workers com stage8/8. Persistência/metadata irregular/erros exatos e schema override completo de LocalRelation seguem parciais. O cliente PySpark não serializa arrays vazios explícitos: harness omite defaults, sem modificar SDK; limitação anterior à RPC permanece. Tentativas e limites em auditoria funcional entrega38 e target/project_audit/2026-12-18-vector-slicer/attempts.json. Próximo candidato Binarizer VectorUDT continua local.

## Atualização posterior — entrega51 (2026-12-18)

Binarizer VectorUDT Transform passou aos workers, mantendo o caminho escalar. Corrigida regra de compactação do core para a estimativa Spark4.3 (12*nnz+28 <8*size+12; empate dense). Core1/1 e Connect relacionado2/2 (escalar/vetorial) recompilados e repetidos Docker passaram; build e E2E finais passaram118 casos e24.000 saídas verificadas em2workers com dois stages8/8. Metadata padrão da dimensão também comparado. Multi-coluna inputCols/outputCols/thresholds continua pendente e é o próximo candidato; persistência completa/metadata irregular/erros exatos não certificados. Evidências da divergência corrigida preservadas em target/project_audit/2026-12-18-binarizer-vector/initial-difference.json; escopo completo na auditoria funcional entrega39.


## Atualização posterior — entrega52 (2026-12-18)

Binarizer multicoluna agora compõe CASE escalar e UDF VectorUDT nos workers, com thresholds individuais/compartilhados, entradas repetidas e validação contra schema original. Corrigido metadata binário escalar. Connect3/3 recompilado no host/Docker e build passaram; referência classic/Connect coincidiu em oito configurações/48 pares linha-configuração/144 células com metadata/nullable e12 negativos. Todas48.000 células de12.000 linhas verificadas em2workers,stage8/8. A execução maior default falhou por ChunkedCachedLocalRelation não traduzida no planner: permanece gap real; harness final aumentou localRelationCacheThreshold para64MiB para testar o transformer por LocalRelation direto. Não declarar o fluxo default grande aprovado. Evidência inicial preservada; detalhes na auditoria funcional entrega40 e target/project_audit/2026-12-18-binarizer-multi/. Persistência completa,metadata irregular,schema lógico UDT e erros exatos seguem não certificados. VectorAssembler continua após collect. Suíte geral final/limpeza/commit pendentes.


## Atualização posterior — entrega53 e revisão consolidada (2026-12-18)

CachedLocalRelation/ChunkedCachedLocalRelation agora são traduzidas nativamente, com uploads CRC/SHA256 exclusivos da sessão e ArtifactStatus isolado. Focais3/3 host/Docker, biblioteca Connect64/64 e build passaram. E2E final default-cache validou12mil linhas/48mil saídas em2workers,stage8/8,sem aumentar localRelationCacheThreshold; protocolo adicional validou legacy/duplicatas/isolamento e negativos. Tentativas de harness com erros e sobreposição de portas estão documentadas honestamente em attempts.json; não contam como validação. Cache novo é em memória, sem certificação de spill/eviction ou schema override completo.

A visão atual dos gaps está em docs/pt/paridade-spark-4.3.0-pendencias-2026-12-18.md, com inventário complementar dos1927registros dos seis CSVs, explicitamente sem certificação dinâmica por linha. A tabela inicial acima é histórica: vários transforms ML já estão distribuídos; lateralJoin correlacionado existe em subset limitado. Permanecem gaps de dados/recuperação, scheduler/serviços, ML/GraphX e semântica/formatos, além da necessidade de repetir a suíte geral final. Commit647bda8 consolidou o pronto, após138testes nas6bibliotecas (mais1subprocesso),antes desta correção.

## Atualização posterior — entrega54, take/first/isEmpty (2026-12-18)

Primeira subparte do P1 accumulators: corrigidos deltas perdidos em take/first/isEmpty por varredura lógica adaptativa e composição de iteradores estreitos, com fronteiras cache/checkpoint. Novos eventos são identificados e deduplicados ao reler cache; payload legado continua legível sem essa garantia. Classic26cenários e Docker native26coincidiram, dois unittest de protocolo passaram host/Docker. O corpus inclui finalizadores, falhas de task, cache/unpersist, partições vazias e union/coalesce/shuffle; ordem após shuffle não certificada. Host23mais3probes de fronteira passou. Detalhes em auditoria funcional entrega42 e target/project_audit/2026-12-18-rdd-take/.

RDD CSV passa a39registros parcialmente testados e43com semântica não verificada (antes36/46); não são APIs completamente certificadas. Permanecem toDF/actions DataFrame, escrita e cartesian, attempts/speculation e diferenças de materialização/scheduling local de Python. Binário Rust reutilizado com hash de f09e952; nenhuma nova compilação release ou suíte geral nesta entrega.

Regressões finais da entrega54:5/5scripts RDD existentes passaram no Docker (geral,checkpoint,disco,linhagem,metadados). Primeira tentativa do geral atingiu600s e foi descartada como incompleta; repetição1800s/uma thread numérica passou. Logs e final-summary.json em target/project_audit/2026-12-18-rdd-take/. Serviço/container encerrado,target74G. Próximo subitem ainda no P1 accumulators: toDF/actions DataFrame.

## Atualização posterior — entrega55, toDF/actions DataFrame (2026-12-18)

Transporte privado de accumulators separado do Arrow implementado no worker Pandas, com collector por ExecutePlan/TaskContext e mensagem observed_metrics antes de ResultComplete. Updates de etapas materializadas e do iterador final são publicados em pontos distintos; o driver aplica após resposta completa, com lock/event IDs. DDL de campos em toDF evita a antiga criação de LocalRelation vazia. Corrigido alias de Observation (keys agora preserva rows). Modo seguro padrão continua sem pickle; classes customizadas exigem a opção explícita de confiança existente.

Classic/Docker/cluster coincidiram23 cenários, incluindo concorrência, cache/schema, limites, escrita CSV e classe customizada;2 workers conectados, mas o provider com controles e os callbacks permanecem locais. Rust69+6+3 passou host/Docker, além de subprocesso de recuperação. A falha inicial do spill era ordem sem contrato: valores idênticos; teste reforçado por ID e bits f64 passou. Cinco unittest Python do protocolo passaram no host, com resultados Docker por script. Detalhes e tentativas na auditoria funcional entrega43 e target/project_audit/2026-12-18-rdd-todf/.

RDD agora40 registros parcialmente testados/15audit_pending/43sem semântica verificada; DataFrame153parcialmente testados/36audit_pending. Essas contagens documentais não são APIs totalmente compatíveis. Restam escrita RDD/cartesian, semântica geral de tarefas/retries/streams parciais, inferência/encoders e execução distribuída dos callbacks, além dos outros P1/P2. Suíte geral/release/deploy final pendente.

Validação final da entrega55: o script RDD geral existente terminou com `RDD OK`/exit0 no Docker; os5 unittest de eventos e os26 cenários de take também passaram. Os23 cenários toDF/actions coincidiram em classic/Docker/cluster. Resumo consolidado em target/project_audit/2026-12-18-rdd-todf/final-summary.json; erro inicial de argv do harness preservado e separado do resultado final. Fontes conferidas contra snapshot.json. Containers/processos desta etapa encerrados, nenhuma porta7077/15002/15019/17397 restante; target81G<150GB. Suíte geral/release/deploy permanece pendente, assim como os gaps explicitados acima.


### Entrega56 — accumulators em RDD.saveAsTextFile

A conversão para texto agora preserva controles privados do RDD e os publica no mesmo ExecutePlan da escrita. Comparação no Docker contra Spark4.3 cobriu fonte de1,3 e2partições (última com cache); valores0..11 e accumulator=12 em todos os casos. O classic gerou1/3/2 arquivos part; o native gerou um em cada cenário, revelando limitação de particionamento já separada no CSV. O teste verifica conteúdo e contador, e não afirma paridade dos arquivos part, codecs, FS remotos ou retries. Evidência em target/project_audit/2026-12-18-rdd-save-text/. Próximo subitem: cartesian.


### Entrega57 — accumulators em cartesian (gap parcial confirmado)

Os deltas de ambos os pais agora atravessam o produto cartesiano pelo canal privado e não aparecem como pares de dados. Seis pares corretos em três cenários no Docker. O Spark clássico reexecutou pais não cacheados conforme partições opostas: contadores6/6 sem cache,3/6 com cache à esquerda,3/2 com ambos cacheados. Native local ficou3/2 nos três; iguala só o caso com ambos cacheados. Assim, o descarte dos controles foi corrigido, mas semântica de reavaliação, scheduling e retries permanece divergente. Não houve simulação por multiplicação porque a tentativa produziu valores incorretos. Evidência em target/project_audit/2026-12-18-rdd-cartesian/.


### Entrega58 — retries/reexecução de accumulators RDD

Teste diferencial Docker clássico/native passou: action que falha após add deixa contador0; repetição de action sem cache conta4 por execução ([4,8]); duas leituras de RDD cacheado aplicam materialização uma vez ([12,12]). O servidor descarta controles de ExecutePlan com erro e event IDs deduplicam replay cacheado. Isso confirma o contrato local de commit/reexecução. Não fecha retries/speculation Spark: callbacks CPython são locais e o executor atual não agenda tentativas distribuídas. Evidência em target/project_audit/2026-12-18-rdd-retry/. Próximo P1: failover após entrega parcial de leitura.


### Entrega59 — failover de leitura após spill

O limite de8MiB antes tornava a tentativa irretentável depois de entregar batches. Agora resultados que excedem o buffer em memória são gravados em Arrow IPC temporário, permanecem ocultos até a execução acabar e são reproduzidos após sucesso. Em falha do scheduler, o buffer e spill da tentativa anterior são descartados antes da submissão ao novo líder. Teste sintético forçou spill com limite1 byte, inseriu sentinel99 na tentativa falha e confirmou que somente [1,2] da nova tentativa chegou ao cliente. `cargo check -p ballista-core --offline --locked` e teste unitário focado passaram. Limites: nenhum cluster HA real; erro de disco temporário retorna erro sem prefixo parcial; escritas continuam sem retry. Evidência target/project_audit/2026-12-18-failover-read/.


### Entrega62 — modo Streaming `update`, subconjunto corrigido

`update` deixou de cair no caminho append. O subconjunto aceita planos simples de agregação (sem filtros/joins posteriores, watermark ou deduplicação) apenas no sink memory: retém entradas, recalcula a agregação e acrescenta ao sink somente linhas de resultado novas ou alteradas em cada trigger. A referência Spark 4.3.0 no Docker confirmou eventos de update acumulados `a=1`, `a=2`, `b=1` em dois triggers; os três testes nativos focais passaram e `cargo check -p engine-connect --offline --locked` passou. Limites: histórico cresce sem limite e a agregação não é incremental; watermark, outros sinks e HA completo permanecem pendentes. Evidências em `target/project_audit/2026-12-18-streaming-update/`.
