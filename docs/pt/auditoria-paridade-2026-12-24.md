# Auditoria de paridade Spark 4.3.0 — 2026-12-24

> Sucedida por [auditoria-paridade-2026-12-25.md](auditoria-paridade-2026-12-25.md). O lote SQL/Connect citado no item 3 foi comitado e validado (159ac65 a 4cff88f); `subtractByKey` segue aberto.

## Escopo e critério

Esta revisão cruzou os inventários CSV de `compat/spark-4.3.0`, a documentação de
compatibilidade e as implementações referenciadas no código. Os rótulos dos CSV
são evidência de estado, não resultados de testes executados nesta rodada:
“auditoria pendente”, “sem evidência” e “subconjunto testado” não provam por si
só que uma função falha. A certificação requer um diferencial por caso com o
Spark 4.3.0 e o frontend aplicável.

## Estado dos inventários

| Superfície | Entradas | Estado atual do inventário |
| --- | ---: | --- |
| RDD PySpark | 106 | 102 subconjuntos locais testados; 4 APIs de saída Hadoop genérica sem runtime/suporte |
| DataFrame PySpark | 212 | 198 subconjuntos nativos testados; 14 entradas classificadas como API/expressão client-side, runtime externo, worker Python ou parcial/local |
| Funções SQL Spark | 573 | 255 parciais; 142 exigem auditoria de cobertura; 58 implementações nativas em auditoria; 58 providers padrão DataFusion e 47 `datafusion-spark` sem evidência; 9 testes de comportamento, 2 de alias e 2 registros de código sem evidência |
| Funções PySpark SQL | 568 | 231 exigem auditoria; 163 têm comportamento Connect testado; 60 permanecem sem verificação Connect; 74 são wrappers Python; 38 são parciais; 1 alias testado e 1 subconjunto parcial testado |
| MLlib e GraphX | 163 | todas estão marcadas como implementação nativa parcial |

As categorias podem conter casos adicionais de frontend ou testes focais em
anotações secundárias do CSV. “Testado” significa apenas os casos listados pelo
inventário; não significa equivalência geral com Spark.

## Gaps confirmados no código ou por oráculo

1. `countByValue`, `distinct` e `intersection` no RDD Rust estavam limitados por
   `Eq + Hash`, que impede o uso direto de `f32`/`f64`; a compilação do teste
   focal confirmou a restrição. O patch atual substitui essa exigência por hash
   portátil Spark/Python e `RddValueCounts`; o oráculo Spark confirmou valores,
   signed zero, tuplas e layout. A suíte completa final de `engine-rdd` passou
   **224/224 em 70 alvos**, incluindo `f32`, `char`, `&str` e
   `into_hash_map()`.
2. O inventário e a busca no código confirmam ausência de suporte genérico a
   `saveAsHadoopDataset`, `saveAsHadoopFile`, `saveAsNewAPIHadoopDataset` e
   `saveAsNewAPIHadoopFile`. São dependências de OutputFormat/Writable e
   filesystem Hadoop; permanecem para o plugin JVM, no fim da fila.
3. Há um lote SQL/Connect recente em commits e alterações adicionais no
   working tree compartilhado. O build `cargo build -j 2 --offline -p spark-rust
   --bins` do Claude estava ativo nesta leitura. As alterações SQL não foram
   incluídas nem declaradas validadas nesta auditoria; a próxima revisão desse
   lote precisa usar os focais correspondentes após o build terminar.
4. A auditoria RDD reproduziu divergência de layout para chaves string em
   `reduceByKey`/`combineByKey`/`aggregateByKey`, `partitionBy` e pair joins:
   Rust usava hash Java onde PySpark 3.10 usa `portable_hash`. Agregações,
   `partitionBy`, `cogroup`, `groupWith`, `join` e joins externos já foram
   corrigidos. A etapa de joins passou 11/11 focais e `engine-rdd` passou
   232/232 em 72 alvos. O oracle com 3+2 partições confirmou cinco partições
   default; `groupWith` com pais 3+2+3 confirmou oito. `subtractByKey` ainda
   usa layout incompatível para strings e chave `-1` (oracle Docker pronto),
   portanto é o próximo gap comprovado. NaN e `None` seguem sem hash portátil
   estável porque CPython depende da identidade do objeto.

## Casos recentes sem diferença reproduzida

- `treeAggregate`/`treeReduce`: a referência Spark cobriu profundidades 1, 2 e
  4, partições vazias, entrada vazia, profundidade inválida e ações repetidas.
  Os casos associativos e os erros observados coincidiram; concatenação
  não associativa depende da ordem do shuffle e não foi tratada como contrato.
- `cartesian` e `saveAsTextFile`: os focais cobrem callbacks/acumuladores,
  partições vazias e ações repetidas. Não foi reproduzida diferença nesses
  comportamentos locais.
- `sampleByKey`, `sampleByKeyExact`, `sortBy`/`sortByKey`, `takeSample`,
  `localCheckpoint` e `persist(DISK_ONLY)` têm oráculos ou focais recentes
  registrados em `COORDINATION.md` e nos relatórios RDD datados; isso verifica
  os cenários listados, sem certificar o runtime distribuído completo.

## Documentação que precisa de alinhamento

- `compat/spark-4.3.0/SOURCES.md` ainda declara agregados antigos para as
  funções SQL e PySpark SQL. Os totais acima foram recalculados diretamente dos
  CSV atuais e devem substituir os agregados antigos depois que o lote SQL
  ativo terminar.
- A varredura encontrou quatro links relativos que não resolvem: `[7..9]` em
  texto (falso positivo de código), dois links em READMEs vendorizados para
  arquivos omitidos do pacote (`vendor/orc-rust/regen.sh` e
  `vendor/sqlparser/docs/custom_sql_parser.md`) e um link com caixa incorreta
  (`vendor/sqlparser/LICENSE.txt`; o arquivo versionado é `LICENSE.TXT`).
- Há referências a artefatos que não existem no checkout: o teste
  `native_connect_writer_v2_memory.rs`, o arquivo gerado
  `spark_builtin_functions.rs` e scripts efêmeros `scratchpad/fz/*.py`. As
  referências a `unity_catalog.rs` e `lakeflow_connect.rs` estão em documentos
  de arquitetura e representam componentes planejados, não código entregue.
- `docs/pt/compatibilidade.md` e `docs/en/compatibility.md` agora esclarecem
  que as 24 consultas são smoke checks, não certificação total, e separam o
  adaptador Python do RDD nativo. Os snapshots datados antigos devem continuar
  identificados como históricos.

## Ordem recomendada de execução

1. **Concluir `subtractByKey` PySpark hash**: corrigir o layout observado para
   strings e inteiros negativos; validar default e partições explícitas contra
   o fixture Spark 4.3.0 e rodar a suíte RDD. O oracle já reproduz a divergência.
2. **Fechar e revisar o lote SQL/Connect ativo**: aguardar o build do Claude,
   executar focais das mudanças não comitadas e olhar regressões antes de
   certificar o snapshot. Não misturar essa validação com RDD.
3. **Sincronizar documentação de referência**: os agregados de RDD, DataFrame e
   ML/Graph em `SOURCES.md` e as referências da roadmap foram atualizados nesta
   revisão; manter os seis CSVs e relatórios por tarefa alinhados às evidências.
4. **Auditar SQL/Connect por grupos de uso**: os CSVs têm 142 assinaturas SQL e
   231 wrappers PySpark marcados para auditoria de cobertura, além de 105
   providers sem prova específica. Esses rótulos não são falhas confirmadas.
   Priorizar coerção/ANSI/nullability, agregações/janelas, strings/regex,
   datas/horas e JSON/CSV; promover um gap só após reproduzi-lo com Spark.
5. **Completar os contratos DataFrame/Connect**: expandir os 198 subconjuntos
   marcados como parciais, cobrindo schemas, argumentos, erros, serialização do
   frontend Python, escala e estado de streaming. Os 14 outros status são
   superfícies cliente/externas ou explicitamente parciais.
6. **MLlib/GraphX e runtime de cluster**: conferir classe/params, metadata,
   persistência e algoritmos; separar os núcleos locais e caminhos Connect já
   verificados de treinamento/execução distribuídos, recovery e serialização.
7. **Plugin JVM/Hadoop por último**: as quatro APIs Hadoop genéricas continuam
   sem OutputFormat/Writable/filesystem; hospedar apenas essas e listeners ou
   callbacks Scala realmente dependentes de JVM no plugin, após fechar o motor
   Rust.

Não há uma porcentagem confiável de paridade total: os CSVs têm níveis de
evidência diferentes e uma contagem por linha trataria incorretamente itens
parciais, wrappers e funções sem exemplos determinísticos.
