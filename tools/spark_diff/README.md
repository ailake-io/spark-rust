# spark_diff

Differential check of engine-sql against Spark 4.3.0, driven by the examples
Spark ships in `DESCRIBE FUNCTION EXTENDED` (1307 examples, 591 functions).

Both sides wrap each query the same way —
`SELECT typeof(cN), CAST(cN AS STRING) ... FROM (query) AS t(c0, ...)` — with
session timezone UTC and the TIME / nanosecond timestamp types enabled, and
compare types, values and whether the query errors.

```bash
SPARK_HOME=~/.local/share/spark-dist/spark-4.3.0-bin-hadoop3   # official tarball
W=$(mktemp -d) && cd "$W"     # spark-sql/spark-shell drop derby files in the cwd
$SPARK_HOME/bin/spark-sql -S -e "SHOW FUNCTIONS" 2>/dev/null | grep -v '^Time taken' > functions.txt
awk '{printf "DESCRIBE FUNCTION EXTENDED `%s`;\n", $0}' functions.txt > describe.sql
$SPARK_HOME/bin/spark-sql -S -f describe.sql 2>/dev/null > describe.out
python3 $REPO/tools/spark_diff/extract_examples.py describe.out > examples.jsonl
SPARK_DIFF_IN=examples.jsonl SPARK_DIFF_OUT=spark.jsonl \
  $SPARK_HOME/bin/spark-shell --master 'local[1]' -I $REPO/tools/spark_diff/spark_side.scala > shell.log 2>&1
(cd $REPO && cargo run -j 2 -p engine-sql --example spark_diff -- "$W/examples.jsonl" "$W/engine.jsonl")
python3 $REPO/tools/spark_diff/compare.py examples.jsonl spark.jsonl engine.jsonl divergences.jsonl
```

`compare.py` prints outcome counts and writes each divergence (`engine_error`,
`type_mismatch`, `value_mismatch`, `engine_accepts_spark_error`) to
`divergences.jsonl`. Functions in its `NONDETERMINISTIC` set only count value
differences as `nondeterministic`.

Run Spark with `--master 'local[1]'`: with more cores Spark splits `VALUES`
rows across partitions and the merge order changes floating-point aggregates
(e.g. `skewness`, `kurtosis`) in the last digits.

Wrapping in `CAST(... AS STRING)` means MAP/STRUCT results also exercise the
engine's complex-to-string cast, which Spark supports.

## First run (2026-12-10, Spark 4.3.0)

| outcome | examples |
|---|---|
| match | 706 (54.0%) |
| engine_error | 433 (33.1%) |
| type_mismatch | 79 (6.0%) |
| value_mismatch | 58 (4.4%) |
| nondeterministic | 17 |
| both_error | 11 |
| engine_accepts_spark_error | 3 |

277 of 574 functions with examples fully match. 265 engine errors are
functions the engine lacks entirely (105 names).
