**Português** | [English](README.md)

# spark-rust

Um motor de dados compatível com o Spark 4.3.0, escrito em Rust e sem JVM.
Clientes Spark existentes se conectam a ele via **Spark Connect** e recebem os
mesmos resultados e os mesmos nomes de coluna do Apache Spark 4.3.0. Roda numa
máquina ou em cluster e traz uma plataforma no estilo Databricks: Unity
Catalog, pipelines declarativos, jobs e ingestão.

```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

(spark.read.parquet("s3://bucket/vendas/")
      .where("pais = 'BR'")
      .groupBy("loja").agg(F.sum("valor").alias("total"))
      .orderBy(F.desc("total"))
      .show())
```

## O que ele faz

- **Spark SQL e DataFrames** sobre Apache DataFusion e Arrow, seguindo a
  semântica do Spark 4.3.0: tipos e divisão ANSI, decimais, datas e fusos,
  janelas, geradores, JSON, arrays/maps/structs, ordinais no `GROUP BY`, nomes
  de coluna do Spark.
- **Servidor Spark Connect 4.3.0**: PySpark, o cliente Scala/Java e outros
  clientes Connect funcionam sem mudança, inclusive `addArtifacts`, `explain`,
  análise de schema, comandos de catálogo e sessões.
- **Arquivos e storage**: Parquet, CSV, JSON, ORC, Avro, texto, Arrow, tabelas
  Delta e Iceberg, JDBC; lidos e gravados em disco local, `s3://`, `gs://`,
  `abfss://` e `oci://`, sem Hadoop. Commits Delta e Iceberg em object storage são
  atômicos; diretórios de partição `k=v/` são descobertos na leitura, como no
  Spark. Ingestão, pipelines e `CREATE TABLE ... LOCATION` no Unity Catalog
  também funcionam em buckets.
- **UDFs Python**: UDFs escalares, Arrow e pandas, `mapInPandas`,
  `applyInPandas` e UDTFs em processos worker Python.
- **Código JVM legado, opcional**: UDFs Java/Scala, JARs e apps JVM do Spark
  Connect existentes rodam por um bridge JVM fora do processo, inclusive no
  cluster. → [código JVM legado](docs/pt/jvm-legado.md)
- **DuckDB e DuckLake, opcional**: lê tabelas DuckLake (com time travel) e roda
  consultas DuckDB por um plugin externo `duckdb`.
  → [DuckDB e DuckLake](docs/pt/duckdb.md)
- **Cluster**: master + workers (Apache Ballista), shuffle via Arrow Flight,
  manifestos Docker Compose e Kubernetes; sem YARN, Hadoop ou ZooKeeper.
- **Plataforma**: Unity Catalog com grants, grupos, owners, row filters,
  column masks e linhagem; usuários com token pessoal e perfis admin /
  writer / reader (sessões Spark Connect restritas para quem não é
  administrador); pipelines declarativos
  no estilo Lakeflow com expectations e CDC, jobs com DAGs, retentativas e
  cron, ingestão incremental gerenciada e UI web.
  → [plataforma](docs/pt/plataforma.md)

## Como ele se compara

As mesmas 24 consultas no Spark 4.3.0 e no spark-rust: mesmos valores e mesmos
nomes de coluna. Benchmark com recursos iguais (4 núcleos e 3 GB cada),
mediana de 5 execuções:

| Consulta | Spark 4.3.0 | spark-rust | DuckDB |
|---|---:|---:|---:|
| `GROUP BY` 1M chaves, 10M linhas | 1.065 ms | **181 ms** | 617 ms |
| join 5M × 1,7M | 983 ms | **92 ms** | 203 ms |
| janela, 2M linhas | 514 ms | **152 ms** | 176 ms |
| agregação, 50M linhas | **65 ms** | 171 ms | 602 ms |

O spark-rust foi o mais rápido em 7 de 10 consultas. Tabela completa,
configuração e ressalvas: [compatibilidade e benchmarks](docs/pt/compatibilidade.md).

## Início rápido

```bash
cargo build --release -p spark-rust
target/release/connect                         # Spark Connect em 127.0.0.1:15002
```

Cluster numa máquina:

```bash
target/release/master &                        # UI em http://127.0.0.1:8080
target/release/worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 target/release/connect
```

Docker: `deploy/docker/build.sh && SPARK_RUST_TOKEN=... docker compose -f deploy/docker/compose.yaml up`.

## Documentação

| | |
|---|---|
| [Primeiros passos](docs/pt/primeiros-passos.md) | compilar, modo local e cluster, UDFs Python |
| [Implantação](docs/pt/implantacao.md) | máquinas, Docker, Kubernetes, object storage, segurança, variáveis de ambiente |
| [Compatibilidade e benchmarks](docs/pt/compatibilidade.md) | comparação com Spark 4.3.0 e DuckDB |
| [Código JVM legado](docs/pt/jvm-legado.md) | UDFs Java/Scala, JARs, apps JVM |
| [DuckDB e DuckLake](docs/pt/duckdb.md) | tabelas DuckLake e consultas DuckDB |
| [Plataforma](docs/pt/plataforma.md) | Unity Catalog, pipelines, jobs, ingestão, UI |
| [Arquitetura](docs/pt/arquitetura.md) | componentes e caminho de uma consulta |

Notas detalhadas por função e o registro de desenvolvimento ficam em
[`docs/`](docs/spark-4.3-compatibility.md) e [`docs/roadmap.md`](docs/roadmap.md).

## Diferenças aceitas e limites

- Código `SparkContext`/RDD além do subconjunto comum de `python/spark_rust_rdd.py`
  (números de partição; formatos Hadoop rodam pelo [bridge JVM](docs/pt/jvm-legado.md) opcional).
- A saída de `EXPLAIN` descreve os operadores executados pelo DataFusion em vez
  do Catalyst/codegen JVM, e a ordem das linhas sem `ORDER BY` é própria e
  estável no spark-rust.
- Collations Unicode usam ICU4X (o Spark usa ICU4J); os locais e regras
  auditados batem com o Spark 4.3.0, podendo existir diferenças pontuais de
  versão de tabelas ICU fora da matriz verificada
  (detalhes em [compatibilidade e benchmarks](docs/pt/compatibilidade.md)).
