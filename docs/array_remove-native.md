# `array_remove` in native SQL and Connect

The Rust Spark SQL adapter delegates element removal to DataFusion's nested
array kernel. Focused tests in
`crates/engine-sql/tests/native_sql_array_remove_compat.rs` and
`crates/engine-connect/tests/native_connect_array_remove.rs` cover:

- removing every matching duplicate while preserving the original order;
- keeping unmatched NULL elements;
- returning NULL for a NULL array or NULL search value;
- coercing an INT array and BIGINT search value to a BIGINT result array.

These cases match the documented Spark 4.3 `array_remove` behavior. Complex
element equality, collation, other coercions, and exact analysis/runtime
diagnostics still need differential verification. The function remains
partial; these focused tests do not establish full Spark parity.

Reference: [Spark SQL `array_remove` in 4.3.0](https://spark.apache.org/docs/4.3.0/api/sql/array-functions/).
