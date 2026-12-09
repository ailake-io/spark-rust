# `array_join` native SQL adapter

The local SQL engine and Spark Connect use the native DataFusion Arrow join
kernel through a Spark semantics adapter. A NULL array, delimiter, or supplied
replacement returns NULL. If the replacement argument is omitted, NULL array
members are skipped; if supplied, NULL members are replaced with its string
value. An explicitly NULL replacement remains distinct from an omitted one and
returns NULL for the row.

Focused tests in `crates/engine-sql/tests/native_sql_array_join_compat.rs` and
`crates/engine-connect/tests/native_connect_array_join.rs` cover skipped NULL
members, replacement text, explicit NULL replacement, and NULL array/delimiter
inputs. Type coercion, collation behavior, CHAR/VARCHAR result metadata, and
full Spark differential coverage remain pending.
