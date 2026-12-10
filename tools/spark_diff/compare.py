"""Compare spark_side.scala and engine-sql spark_diff outputs.

Usage: python3 compare.py examples.jsonl spark.jsonl engine.jsonl [report.jsonl]
Prints a summary per outcome and per function; optionally writes every
divergence as JSON lines.
"""
import collections
import json
import sys

# Functions whose values legitimately differ run to run.
NONDETERMINISTIC = {
    "rand", "random", "randn", "uuid", "shuffle", "current_date", "current_timestamp",
    "now", "localtimestamp", "curdate", "current_time", "unix_timestamp", "monotonically_increasing_id",
    "spark_partition_id", "input_file_name", "current_user", "user", "session_user",
    "current_catalog", "current_database", "current_schema", "version", "reflect", "java_method",
    "try_reflect", "randstr", "uniform", "current_timezone",
}


def load(path):
    return [json.loads(line) for line in open(path)]


examples, spark, engine = (load(path) for path in sys.argv[1:4])
outcomes = collections.Counter()
by_function = collections.defaultdict(collections.Counter)
divergences = []
for example, expected, actual in zip(examples, spark, engine):
    function = example["fn"]
    if not expected["ok"] and not actual["ok"]:
        outcome = "both_error"
    elif not expected["ok"]:
        outcome = "engine_accepts_spark_error"
    elif not actual["ok"]:
        outcome = "engine_error"
    elif expected["types"] != actual["types"] and expected["rows"]:
        outcome = "type_mismatch"
    elif expected["rows"] != actual["rows"]:
        outcome = "nondeterministic" if function in NONDETERMINISTIC else "value_mismatch"
    else:
        outcome = "match"
    outcomes[outcome] += 1
    by_function[function][outcome] += 1
    if outcome not in ("match", "both_error", "nondeterministic"):
        divergences.append({"fn": function, "outcome": outcome, "sql": example["sql"],
                            "spark": expected, "engine": actual})

total = sum(outcomes.values())
for outcome, count in outcomes.most_common():
    print(f"{outcome:30} {count:5}  {100 * count / total:5.1f}%")
clean = sorted(f for f, c in by_function.items() if set(c) <= {"match", "both_error", "nondeterministic"})
print(f"functions fully matching: {len(clean)}/{len(by_function)}")
if len(sys.argv) > 4:
    with open(sys.argv[4], "w") as report:
        for divergence in divergences:
            report.write(json.dumps(divergence) + "\n")
