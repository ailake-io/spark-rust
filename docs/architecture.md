# Arquitetura inicial

## Fronteira sem JVM

O workspace Cargo é o runtime padrão e deve continuar construindo sem JDK. O
`engine-core` recebe planos e dados Rust; ele não carrega JVM, JNI, classes
Java, nem depende do plugin. Integrações com formatos e protocolos abertos
devem ser implementadas no lado Rust.

### Regra para decidir onde implementar

1. Se a funcionalidade pode ser feita com protocolos abertos, formatos
   documentados ou código nativo, ela pertence ao motor Rust — inclusive
   conectores, parser, otimização, execução, streaming e APIs do motor.
2. Se precisa executar bytecode Java/Scala ou uma biblioteca `.jar` sem
   substituto nativo, ela roda no sidecar e é acessada pela SPI.
3. Uma funcionalidade ausente ou incompleta em Rust não pode ser encaminhada
   automaticamente à JVM. O padrão é informar que ela não é suportada; o plugin
   só é acionado quando uma dependência JVM explícita estiver configurada.

Essa regra deixa visível quando um plano usa uma integração legada e mantém o
conjunto de recursos do motor independente da JVM.

O `engine-spi` descreve chamadas opcionais ao sidecar JVM. O contrato de
transporte em `proto/internal/plugin.proto` troca metadados e payloads (Arrow
IPC nas operações de lote). O processo Rust opera sem registrar plugin algum.
`plugins/jvm-bridge` é um projeto Gradle isolado e não é membro do build Cargo.

## Núcleo local em memória

O primeiro executor é deliberadamente local e em memória. A árvore de plano
suporta fontes `Values`, filtros, projeções, limite, ordenação, remoção de
duplicatas, equi-joins locais e agregações (`COUNT`, `SUM`, `MIN`, `MAX`). O
plano valida referências a colunas antes de avaliar as linhas, inclusive quando
a entrada está vazia. O executor ainda é local e em memória; o SQL colunar é o
caminho para processamento vetorizado.

O crate `engine-rdd` inicia uma API RDD Rust com transformações preguiçosas
(`map`, `filter`, `flat_map`, operações por partição, `glom`, `union`, `zip`,
`zip_partitions`, `zip_with_index`, `zip_with_unique_id`, `sort_by`, `sample`, `random_split`,
`distinct`, `intersection`, `subtract`, `coalesce`, `repartition` e operações de pares como
`partition_by`, `subtract_by_key`, `filter_by_range`,
`repartition_and_sort_within_partitions`, `sample_by_key`, `reduce_by_key`,
`combine_by_key`, `aggregate_by_key`,
`fold_by_key`, `group_by`, `group_by_key`, `cogroup`, `sort_by_key`, `lookup`,
joins internos/externos e produto cartesiano), além de ações locais (`collect`,
`count`, `count_by_value`, `take`, `take_sample`, `reduce`, `fold`, `aggregate`,
`foreach`, `foreach_partition`, `collect_as_map`, `reduce_by_key_locally`, `top`,
`take_ordered`, `to_local_iterator` e `save_as_text_file`). `to_local_iterator`
mantém apenas uma partição materializada por vez. `save_as_text_file` grava um
diretório local novo com um arquivo por partição e `_SUCCESS`; suporta os tipos
Rust que implementam `Display`, sem codecs de compressão ou URIs de Hadoop.
`tree_aggregate` e `tree_reduce` combinam resultados de partições em níveis de
árvore e exigem profundidade positiva.
`checkpoint_to(path)` materializa cada partição em disco local e retorna um RDD
que lê somente os arquivos gravados. Os valores precisam implementar serde;
serde/bincode é um formato interno e não substitui o `checkpoint()` configurado
por SparkContext nem seus arquivos compatíveis com a JVM.
`sort_by_key_with_partitions` aceita quantidade explícita de partições e evita
dividir a mesma chave entre duas faixas de saída.
As variantes `*_with_partitions` de `reduce_by_key`, `combine_by_key`,
`aggregate_by_key`, `fold_by_key`, `group_by_key` e `cogroup` permitem escolher
a quantidade de partições de saída; `join` e as junções externas também aceitam
essa opção, seguindo as sobrecargas PairRDD do Spark.
O particionamento de chaves escalares (`bool`, inteiros e `String`) usa os
hash codes Java/Scala do `HashPartitioner`; chaves Rust sem representação JVM
equivalente mantêm um fallback `Hash` Rust e ainda não prometem
paridade de partição entre linguagens. `Option` sobre esses escalares mapeia
`None` para a partição zero, como a chave nula no Spark.
`RddPartitioner<K>` permite implementar particionadores customizados em Rust e
usá-los em `partition_by`, `combine_by_key`, `reduce_by_key`, `aggregate_by_key`,
`fold_by_key`, `group_by_key`, `cogroup` e nas junções internas/externas; índices
fora do intervalo configurado retornam erro explícito na avaliação. As
sobrecargas recebem o particionador como argumento e mantêm o cálculo de chaves
e agregações no motor Rust.
Para `Rdd<f64>`, `stats`, `sum`, `mean`, variância e desvio padrão
populacionais/amostrais acumulam por partição e mesclam os contadores com a
fórmula estável entre grupos. `histogram_by_buckets` usa intervalos abertos à
direita, exceto o último, e `histogram` cria limites uniformes a partir dos
valores finitos observados. As ações aproximadas com timeout
(`meanApprox`/`sumApprox`) dependem do scheduler e continuam pendentes.
`take_sample` retorna
amostras uniformes de tamanho fixo localmente, mas não reproduz a sequência da
estratégia de amostragem com retries do Spark. `cache`/`persist` materializa
cada partição sob demanda em memória local; `unpersist` desativa esse cache e
limpa as partições materializadas. A auditoria de fonte do `sample` encontrou
implementações Rust para XORShift, gap sampling e o algoritmo Poisson Commons
Math 3.6.1; o validador agora aceita a tolerância de arredondamento `1e-6` usada
pelos samplers Spark, exceto entradas não finitas. `sample_by_key` compartilha
um fluxo XORShift por partição para Bernoulli e mantém Poisson por fração e
partição. Essas implementações continuam parciais: nenhuma comparação runtime
ou teste diferencial foi feita, portanto a sequência não está validada.
`sample_by_key_exact` escolhe localmente `ceil(contagem * fração)` por estrato,
mas não reproduz as passagens adicionais, limites de aceitação, waitlists nem a
reexecução seeded de Spark. Ter a mesma contagem não comprova paridade de saída.
Ainda faltam
scheduler distribuído, serialização segura de closures, recuperação por lineage
e shuffle entre workers. Esses itens continuam no motor Rust; RDD/JAR Java ou
Scala permanece isolado no plugin.

O crate `engine-sql` inicia a camada colunar nativa com DataFusion/Arrow e
`datafusion-spark`: sessões isoladas, dialeto Spark, funções Spark fornecidas
por essa crate, registro explícito de CSV/Parquet e saída em `RecordBatch`. O
planner também registra em Rust `zeroifnull` e `nullifzero` com tipos numéricos
preservados; as duas entradas estão marcadas como parciais até comparação
diferencial com Spark 4.3.0. O
SQL mantém DDL, DML e comandos de sessão habilitados quando suportados pelo
backend, além de aceitar tabelas temporárias registradas com lotes Arrow
diretamente do Rust. As fontes nativas iniciais são CSV, JSON, Arrow IPC, Avro
e Parquet; há escrita de CSV, JSON e Parquet. A cobertura Spark ainda é parcial
e deve crescer no runtime Rust; esta integração não encaminha lacunas à JVM. O
executor de linhas acima continua útil para prototipar semântica, mas não é o
caminho colunar de produção.
Uma regra nativa do analisador ordena por chave mapas presentes em argumentos
de agregações `DISTINCT`, inclusive quando aparecem dentro de structs ou arrays,
antes de o otimizador reescrever a agregação.

`SparkSessionOptions` liga ANSI por padrão, seguindo Spark 4.x, e aceita um
timezone explícito por sessão. O padrão tenta detectar o timezone local por
`TZ` ou pelo link `/etc/localtime`; se o ambiente não expuser um identificador
IANA ou offset, o backend fica sem timezone definido e a aplicação deve
informá-lo.

## Evolução da SPI

O protocolo inicial identifica plugin, operação e versão e permite transportar
payload binário por gRPC. Autenticação, timeouts e compatibilidade de versões
com negociação ainda precisam ser implementados. A ponte não pode entrar no
caminho interno de operadores como joins e shuffle; seu uso deve ocorrer em
fronteiras explícitas (UDF JVM ou fonte/sink baseada em JAR).


## Spark Connect nativo

`proto/spark/connect` mantém as definições oficiais da tag Spark 4.3.0 e
`engine-connect` gera seus tipos protobuf/gRPC. Essa camada é independente do
plugin JVM e pode atender clientes PySpark Spark Connect quando a relação enviada
tem suporte no tradutor Rust. A sessão atual traduz consultas SQL e várias
relações: leitura de tabela e `LocalRelation` Arrow, `range`, projeção,
`withColumn`, renomeação/remoção de colunas, filtro, ordenação, limite, offset,
distinct, agregação, joins, operações de conjunto, pivot, `na.fill`, `na.drop`,
replace e `show()`. Os leitores locais incluem CSV, JSON, Parquet, Avro, Arrow
IPC, texto e ORC. A execução serializa lotes Arrow IPC.

Essa cobertura segue parcial: opções e semântica variam por formato e operação.
O serviço gRPC atende execução de planos, análise de schema e ciclo de vida da
sessão; RPCs de streaming/artefatos e outras relações Connect ainda faltam.
O inventário versionado registra cada operação e suas lacunas. O objetivo é
traduzir diretamente para Rust as relações que podem ser executadas sem JVM,
sem encaminhar lacunas de cobertura para o sidecar.
