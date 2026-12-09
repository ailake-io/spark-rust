# Native `to_json`

`crates/engine-sql/src/to_json.rs` contains a standalone DataFusion scalar UDF
implementation for Spark SQL `to_json(expr[, options])`. It returns UTF-8 JSON
for struct, array, and map expressions and uses Arrow's JSON encoder. The
default `ignoreNullFields=true` omits null-valued struct fields; setting
`ignoreNullFields` to `false` keeps those fields as JSON `null`. The option key
is matched without case sensitivity. Spark 4.3.0 also takes its no-option
default from `spark.sql.jsonGenerator.ignoreNullFields`; this local UDF has no
session-config dependency and therefore uses the Spark default value `true`.

## Connect path and registration

PySpark Connect 4.3.0 implements `DataFrame.toJSON()` as a Project selecting
`to_json(struct(*))` aliased to `value`. The engine SQL registers
`ToJsonFunction::new()` under `to_json`; the Connect Project translator detects
this nested pattern and expands the star against the input schema before
resolving it through `NativeSession::call_native_function`.

This special expansion currently covers the `DataFrame.toJSON()` shape
`Alias(to_json(struct(*)))`. Other nested uses of `UnresolvedStar` still need
general recursive expansion.

## Local bounds and current differences

The implementation caps each invocation at 1,000,000 rows, 128 MiB of Arrow
input, 16 MiB per output value, and 64 MiB total output. Nested types are
limited to depth 64. Map keys currently must be UTF-8 strings because the Arrow
JSON writer accepts only string map keys; Spark 4.3.0 can stringify other map
key types. Supported options include `ignoreNullFields`, `dateFormat` for
numeric year/month/day and textual month/weekday fields, and `timestampFormat`
for numeric year/month/day/hour/minute/second/fraction fields. Quoted literals
are supported. `sortKeys=true` sorts struct and string-map keys recursively in
the emitted JSON while preserving array order and decimal number precision.
`writeNonAsciiCharacterAsCodePoint=true` escapes non-ASCII JSON string contents
as uppercase UTF-16 `\uXXXX` code points, including surrogate pairs for
supplementary characters. `pretty=true` uses Spark/Jackson object indentation,
field separators, and inline array separators; it composes with `sortKeys` and
non-ASCII escaping.
Timezone/era tokens, locale-specific names, variant values,
and Spark's session-config override remain unsupported.
Other timestamp formats, decimal/binary formatting, and non-string map keys
remain partial. Errors are returned when local bounds or supported type
requirements are exceeded.

Spark 4.3.0 source references:

- [`StructsToJson` expression and accepted struct/array/map/variant inputs](https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/jsonExpressions.scala#L3467-L3598)
- [`ignoreNullFields` default from SQL configuration](https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/json/JSONOptions.scala#L1034-L1058)
- [PySpark Connect `DataFrame.toJSON()`](https://github.com/apache/spark/blob/v4.3.0/python/pyspark/sql/connect/dataframe.py)
