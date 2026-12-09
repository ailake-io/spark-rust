# Native JSON lines for a DataFrame plan

`ConnectSession::execute_plan_json_partitions` executes a Spark Connect plan in
Rust and emits one compact JSON object per row. It keeps the executor's local
partition boundaries so a future Python/RDD adapter can wrap each partition
without collecting the entire result into one list. Explicit `null` fields are
preserved.

The Connect Project translator also expands the nested `struct(*)` used by
PySpark's `DataFrame.toJSON()` into the input columns. The SQL `to_json` UDF is
registered in the Rust engine, so `DataFrame.toJSON()` plans execute natively
through Connect. This API exposes a lazy DataFrame expression; the helper
`execute_plan_json_partitions` remains available when callers specifically
need local partitioned JSON strings. The helper returns UTF-8 JSON only;
`use_unicode=False` and Spark's exact JSON option/format behavior are not fully
implemented.

For notebook safety, a single call is limited to 1,000,000 rows, 100,000 Arrow
batches, 128 MiB of input Arrow arrays, and 128 MiB of encoded UTF-8 JSON. An
input above any limit returns an explicit error. It uses Arrow JSON's compact
line-delimited representation; Spark-specific timestamp/decimal formatting and
all nested-type edge cases still need differential compatibility work. The
current `to_json` provider supports nested structs, lists, maps with string
keys, and `ignoreNullFields`; other JSON options and Spark's full timestamp,
decimal, variant, and diagnostic behavior remain partial.
