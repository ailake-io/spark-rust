**Português** | [English](../en/duckdb.md)

# DuckDB e DuckLake

O DuckDB é um plugin externo opcional, como o bridge JVM: o spark-rust não
embute nenhuma biblioteca do DuckDB. Ele executa o programa `duckdb`
(`SPARK_RUST_DUCKDB`, padrão `duckdb` no `PATH`), que grava as linhas num
arquivo Parquet privado; o motor carrega esse arquivo e depois o apaga.

## Lendo tabelas DuckLake

```python
vendas = (spark.read.format("ducklake")
          .option("catalog", "/data/lake/meta.ducklake")   # ou sqlite:/..., postgres:...
          .option("data_path", "/data/lake/data/")         # quando o catálogo precisar
          .load("main.vendas"))                            # tabela ou schema.tabela

antiga = (spark.read.format("ducklake")
          .option("catalog", "/data/lake/meta.ducklake")
          .option("version", "3")                          # time travel para o snapshot 3
          .load("vendas"))
```

Quem resolve o snapshot é o próprio DuckLake, então deletes, updates e linhas
guardadas no catálogo são aplicados. Ler os Parquet da tabela direto com
`spark.read.parquet` **não** é equivalente: perde as alterações que o DuckLake
guarda em arquivos de delete ou no catálogo.

Escrita: o spark-rust grava Parquet e o DuckLake registra os arquivos sem
copiá-los:

```python
df.write.parquet("/data/exports/pedidos")
```
```sql
-- no DuckDB
CALL ducklake_add_data_files('lake', 'pedidos', '/data/exports/pedidos/part-0.parquet');
```

## Rodando consultas no DuckDB

```python
df = (spark.read.format("duckdb")
      .option("database", "/data/app.duckdb")    # opcional, aberto só para leitura
      .option("query", "SELECT * FROM pedidos WHERE total > 100")
      .load())
```

Isso executa SQL do cliente no DuckDB, por isso vem **desligado**; habilite no
servidor Connect com `SPARK_RUST_DUCKDB_QUERY=1`.

## Segurança

- O SQL do cliente vai para a função `query()` do DuckDB como texto entre
  aspas: um único SELECT, nunca colado no script.
- Antes de usar qualquer valor do cliente, o DuckDB é travado: nenhuma
  extensão pode ser instalada ou carregada (extensões da comunidade podem
  executar comandos no shell) e a configuração não pode ser revertida. Só
  `ducklake` (e `sqlite`, `postgres` ou `mysql` para esses tipos de catálogo)
  é carregado antes.
- As entradas não podem ter quebra de linha, então não chegam aos comandos de
  ponto do CLI, como `.shell`.
- `catalog`, `data_path` e `database` podem apontar para qualquer arquivo que
  o servidor Connect consiga ler, o mesmo acesso que `spark.read.parquet(caminho)`
  já dá a um cliente autenticado.

## Limites

- As linhas passam por um arquivo Parquet e pela memória. Para tabelas maiores
  que a memória do servidor Connect, exporte pelo DuckDB para object storage e
  leia de lá.
- Somente leitura: o spark-rust não grava snapshots no DuckLake.
