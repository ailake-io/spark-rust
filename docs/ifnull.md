# `ifnull` native SQL implementation

The local SQL engine and Spark Connect provide a native Rust
`ifnull(expr1, expr2)` with exactly two arguments. It returns `expr1` when non-NULL and
otherwise returns `expr2`; both inputs are coerced to a common type. The
fallback expression is conditional, and the result is nullable only when both
inputs may be NULL, matching Catalyst's coalesce behavior.

Decimal and complex-type coercion details and exact diagnostics still need a
differential Spark 4.3 audit.
