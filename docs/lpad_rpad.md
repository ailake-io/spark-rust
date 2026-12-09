# `lpad` and `rpad`

The native SQL implementation in `engine-sql/src/pad.rs` provides Spark 4.3
semantics for `lpad(str, len[, pad])` and `rpad(str, len[, pad])`:

- String values are measured and truncated by Unicode code point. The default
  pad is a space.
- Binary values stay binary when `pad` is omitted or is also binary. Their
  lengths and truncation are measured in bytes, and the default pad is `0x00`.
- A mixed string/binary value and explicit pad take Spark's string overload
  through implicit casts. Empty pads leave a short input unchanged; nonpositive
  lengths return an empty value. NULL in any supplied argument propagates.
- Results are limited locally to 16 MiB per value and 64 MiB per batch. String
  expansion uses a conservative four-bytes-per-code-point check before building.

Spark's legacy switch is named
`spark.sql.legacy.lpadRpadAlwaysReturnString` and defaults to `false` in Spark
4.3. The Rust session implements this setting, including Connect Set/Get/
Unset and the legacy always-STRING overload. Changing it registers fresh
function providers for queries analyzed afterward. String collation metadata
and exact Catalyst analysis diagnostics are not preserved yet.

Separate `PadFunction::lpad()` and `PadFunction::rpad()` UDF instances are
registered for local SQL and Spark Connect. Both paths share this module.
