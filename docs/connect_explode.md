# Native SQL and Connect generators

Spark Connect expressions `explode(array_column)` and
`explode_outer(array_column)` are translated as a native DataFusion Unnest
plan followed by the requested Project. The temporary expansion column is
kept internal, and the original array column remains available to other
selected expressions. Ordinary local SQL such as
`SELECT explode(array_column) FROM source` uses Spark-dialect AST rewriting to
DataFusion's native `UNNEST`/`UNNEST_OUTER` expression. Unaliased SQL calls use
Spark's default output name `col`.

The Connect implementation supports one generator in a Project, one direct
column reference, and ARRAY values backed by Arrow List, LargeList, or
FixedSizeList. `explode` drops null and empty arrays. `explode_outer` emits a single null element for null and empty arrays. The
generated output defaults to `col`; a direct Project alias is preserved. The
SQL-text rewrite applies only to direct `explode`/`explode_outer` SELECT-list
expressions. Connect also handles `posexplode` and `posexplode_outer` by
expanding one aligned index array, exposing zero-based 32-bit `pos` followed by
`col`; outer mode preserves null and empty arrays with a null position and
value. Local SQL text support for `posexplode` remains pending.

Map expansion (`key`, `value`), `inline`, `stack`, generator expressions
nested inside other expressions, multiple generators in one Connect Project,
and exact Spark analysis diagnostics remain unsupported. Table-valued-function
forms outside a Project are also not translated. The runtime
does not materialize the expanded result to translate the plan.

Reference: [Spark 4.3 PySpark `explode`](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.functions.explode.html)
and [DataFusion Unnest](https://docs.rs/datafusion/56.0.0/datafusion/dataframe/struct.DataFrame.html#method.unnest_columns_with_options).
