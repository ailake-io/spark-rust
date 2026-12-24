# Auditoria de paridade Spark 4.3.0 — 2026-12-24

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
3. Há um lote SQL/Connect grande já commitado em `9784403` e alterações SQL
   adicionais no working tree. Um `cargo build -p spark-rust --bins` do Claude
   está ativo. Este relatório não declara esse lote adicional validado nem
   certificado por suíte geral.
4. A auditoria RDD reproduziu divergência de layout para chaves string em
   `reduceByKey`/`combineByKey`/`aggregateByKey` e `partitionBy`: Rust usava
   hash Java enquanto PySpark 3.10 usa `portable_hash`. Os caminhos padrão de
   agregação foram corrigidos e passaram a suíte registrada; `partitionBy` foi
   corrigido para inteiros, strings, valores `Some`, tuplas e floats finitos;
   os focais passaram 21/21 e `engine-rdd` passou 228/228 em 71 alvos. NaN e
   `None` continuam explicitamente sem hash portátil porque CPython depende da
   identidade do objeto para esses valores. Joins e `subtractByKey` permanecem
   na próxima auditoria.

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

1. **Fechar o lote SQL/Connect ativo**: esperar o build do Claude, executar os
   alvos focais alterados e revisar as regressões antes de incorporar mudanças
   adicionais. Preservar a separação entre alterações já commitadas e o
   working tree ainda ativo.
2. **Fechar hash de chaves RDD PySpark**: floats, agregações e `partitionBy`
   passaram os focais registrados e a suíte `engine-rdd` (228/228). Joins e
   `subtractByKey` são a próxima auditoria para `portable_hash`; NaN e `None`
   seguem sem hash estável entre processos Python.
3. **Sincronizar inventários e relatórios**: corrigir os agregados de
   `SOURCES.md`, ligar cada estado parcial a um teste reproduzível e remover ou
   rotular referências antigas sem código correspondente.
4. **Auditar SQL por grupos de alto uso**: priorizar os 142 itens de cobertura
   pendente e providers sem evidência, agrupando por coerção/ANSI, agregados e
   janelas, strings/regex, coleções/maps, datas/horas e JSON/CSV. Só promover a
   “gap confirmado” depois de reproduzir diferença com Spark.
5. **Completar o frontend DataFrame/Connect**: verificar as 60 funções Connect
   não verificadas, as 37 com frontend Python pendente e os wrappers sem prova
   de serialização; depois expandir os subconjuntos das 198 APIs DataFrame.
6. **MLlib/GraphX e runtime distribuído**: separar semântica local já testada
   de treinamento/execução distribuída, persistência, recovery e protocolos;
   priorizar blocos completos de API em vez de marcar linhas parciais como
   prontas.
7. **Plugin JVM/Hadoop por último**: implementar as quatro saídas Hadoop
   genéricas e os outros itens que realmente requerem JVM somente depois de
   fechar o motor Rust.

Não há uma porcentagem confiável de paridade total: os CSVs têm níveis de
evidência diferentes e uma contagem por linha trataria incorretamente itens
parciais, wrappers e funções sem exemplos determinísticos.
