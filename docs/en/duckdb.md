[Português](../pt/duckdb.md) | **English**

# DuckDB and DuckLake

DuckDB is an optional external plugin, like the JVM bridge: spark-rust links
no DuckDB library. It runs the `duckdb` executable (`SPARK_RUST_DUCKDB`,
default `duckdb` on `PATH`), which writes the rows to a private Parquet file
that the engine loads and then deletes.

## Reading DuckLake tables

```python
sales = (spark.read.format("ducklake")
         .option("catalog", "/data/lake/meta.ducklake")   # or sqlite:/..., postgres:...
         .option("data_path", "/data/lake/data/")         # when the catalog needs it
         .load("main.sales"))                             # table or schema.table

old = (spark.read.format("ducklake")
       .option("catalog", "/data/lake/meta.ducklake")
       .option("version", "3")                          # time travel to snapshot 3
       .load("sales"))
```

DuckLake itself resolves the snapshot, so deletes, updates and rows inlined
in the catalog are applied. Reading the table's Parquet files directly with
`spark.read.parquet` is **not** equivalent: it misses changes that DuckLake
keeps in delete files or in the catalog.

Writing: spark-rust writes Parquet and DuckLake registers the files without
copying them:

```python
df.write.parquet("/data/exports/orders")
```
```sql
-- in DuckDB
CALL ducklake_add_data_files('lake', 'orders', '/data/exports/orders/part-0.parquet');
```

## Running DuckDB queries

```python
df = (spark.read.format("duckdb")
      .option("database", "/data/app.duckdb")    # optional, opened read-only
      .option("query", "SELECT * FROM orders WHERE total > 100")
      .load())
```

This runs client SQL in DuckDB, so it is **off by default**; enable it on the
Connect server with `SPARK_RUST_DUCKDB_QUERY=1`.

## Security

- Client SQL is passed to DuckDB's `query()` function as a quoted string: one
  SELECT, never spliced into the script.
- Before any client value is used, DuckDB is locked: no extension can be
  installed or loaded (community extensions can run shell commands) and the
  configuration cannot be changed back. Only `ducklake` (and `sqlite`,
  `postgres` or `mysql` for those catalog types) is loaded beforehand.
- Inputs cannot contain line breaks, so they cannot reach the CLI's
  dot-commands such as `.shell`.
- `catalog`, `data_path` and `database` may point at any file the Connect
  server can read, the same access `spark.read.parquet(path)` gives to an
  authenticated client.

## Limits

- Rows travel through one Parquet file and memory. For tables larger than
  the Connect server's memory, export them with DuckDB to object storage and
  read that.
- Read-only: spark-rust does not commit DuckLake snapshots itself.
