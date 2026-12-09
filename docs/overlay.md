# Native `overlay`

`engine-sql/src/overlay.rs` implements Spark SQL `overlay(input, replace, pos[, len])`
for UTF-8 strings and binary values. It preserves the input type and requires the
replacement to have the same STRING or BINARY type.

String positions count Unicode code points; binary positions count bytes. The
position follows Spark's 1-based SQL substring behavior, including zero and
negative positions. If `len` is omitted or negative, the replaced width is the
replacement's character/byte length. A zero width inserts the replacement and
NULL in any argument propagates.

The local engine caps output at 16 MiB per value and 64 MiB per batch. Spark
Connect uses the same registered native SQL function. String collation metadata
is not preserved, and exact Spark Catalyst analysis diagnostics are not
emulated.

Register `OverlayFunction::new()` in `NativeSession::with_options` in
`crates/engine-sql/src/lib.rs`; Connect resolves SQL scalar functions through
that native session registry.
