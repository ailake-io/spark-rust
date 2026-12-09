# `array_join` native SQL adapter

The local SQL engine and Spark Connect use the native DataFusion Arrow join
kernel through a Spark semantics adapter. A NULL array, delimiter, or supplied
replacement returns NULL. If the replacement argument is omitted, NULL array
members are skipped; if supplied, NULL members are replaced with its string
value. An explicitly NULL replacement remains distinct from an omitted one and
returns NULL for the row.

Type coercion, collation behavior and CHAR/VARCHAR result metadata still need a
differential Spark 4.3 audit.
