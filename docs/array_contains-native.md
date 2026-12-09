# Native `array_contains`

The Rust SQL provider replaces DataFusion `array_has` for Spark's
`array_contains`. It returns `true` on a match, `false` when no match exists
and there are no null elements, and `NULL` when no match exists but at least
one array element is null. Null arrays and null search values return `NULL`.
This matches Spark's three-valued membership behavior and is available to local
Spark SQL and Connect/PySpark function plans through the same provider.

Arrow `List`, `LargeList`, and `FixedSizeList` values are supported. The local
provider bounds each invocation to 1,000,000 rows, 128 MiB of Arrow array data,
and 8,000,000 scanned elements to keep notebook execution bounded. Numeric
coercion follows DataFusion's array-and-element coercion; Spark-specific
coercion diagnostics, nested complex equality, and broader differential
coverage remain incomplete.

Reference: [Spark 4.3.0 array functions](https://spark.apache.org/docs/4.3.0/sql-ref-functions-builtin.html).
