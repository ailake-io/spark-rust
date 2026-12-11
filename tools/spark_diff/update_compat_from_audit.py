"""Append audit-verification markers to compat/spark-4.3.0/spark_sql_builtin.csv.

Classifies every differential-audit example with the same rules as
compare.py (imports its definitions), then for each CSV row whose function
has no real divergence (value/type/engine errors) appends
`;audit_4_3_0_verified` (or `;audit_4_3_0_no_deterministic_examples` when
all examples are nondeterministic/both-error) to implementation_status.
Idempotent: rows already carrying a marker are left untouched.

Usage:
  python3 update_compat_from_audit.py [examples.jsonl spark.jsonl engine.jsonl] [csv]
Defaults resolve under target/spark_diff/ and compat/spark-4.3.0/.
"""

import csv
import collections
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPARE = ROOT / "tools" / "spark_diff" / "compare.py"


def load_compare_defs():
    source = COMPARE.read_text()
    head = source.split("examples, spark, engine =")[0]
    namespace = {}
    exec(head, namespace)
    return namespace


def classify(examples, spark, engine, defs):
    rows_match = defs["rows_match"]
    numeric_match = defs["numeric_aggregate_rows_match"]
    is_nondeterministic = defs["is_nondeterministic"]
    by_function = collections.defaultdict(collections.Counter)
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
        elif not (
            rows_match(function, example["sql"], expected["rows"], actual["rows"])
            or numeric_match(function, expected["rows"], actual["rows"])
        ):
            outcome = (
                "nondeterministic"
                if is_nondeterministic(function, example["sql"])
                else "value_mismatch"
            )
        else:
            outcome = "match"
        by_function[function][outcome] += 1
    return by_function


def main():
    base = ROOT / "target" / "spark_diff"
    paths = sys.argv[1:4]
    examples_path, spark_path, engine_path = (
        [Path(p) for p in paths]
        if len(paths) == 3
        else [
            base / "examples.jsonl",
            base / "examples.spark.jsonl",
            base / "examples.engine_final.jsonl",
        ]
    )
    csv_path = (
        Path(sys.argv[4])
        if len(sys.argv) > 4
        else ROOT / "compat" / "spark-4.3.0" / "spark_sql_builtin.csv"
    )
    defs = load_compare_defs()
    load = defs["load"]
    by_function = classify(
        load(examples_path), load(spark_path), load(engine_path), defs
    )

    def marker_for(function):
        counter = by_function.get(function)
        if not counter or set(counter) - {"match", "both_error", "nondeterministic"}:
            return None
        if counter.get("match"):
            return "audit_4_3_0_verified"
        return "audit_4_3_0_no_deterministic_examples"

    with open(csv_path, newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = reader.fieldnames
        rows = list(reader)

    updated = 0
    for row in rows:
        match = re.match(r"([A-Za-z_][A-Za-z0-9_]*)", row["signature"].strip())
        if not match:
            continue
        marker = marker_for(match.group(1))
        if marker and marker not in row["implementation_status"]:
            row["implementation_status"] = f"{row['implementation_status']};{marker}"
            updated += 1

    with open(csv_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f"{csv_path}: marked {updated}/{len(rows)} rows")


if __name__ == "__main__":
    main()
