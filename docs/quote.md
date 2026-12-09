# `quote` native SQL implementation

The native Rust `quote(str)` UDF wraps a string in single quotes and prefixes
each embedded single quote with a backslash, matching Spark 4.3. Other
characters, including existing backslashes, are preserved; NULL input returns
NULL, and the result field is nullable as in Catalyst. For notebook safety,
output is capped at 64 MiB per batch.

String coercion and collation error details remain subject to differential
Spark comparison.
