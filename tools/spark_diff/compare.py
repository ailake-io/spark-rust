"""Compare spark_side.scala and engine-sql spark_diff outputs.

Usage: python3 compare.py examples.jsonl spark.jsonl engine.jsonl [report.jsonl]
Prints a summary per outcome and per function; optionally writes every
divergence as JSON lines.
"""
import collections
import json
import re
import sys

# Functions whose values legitimately differ run to run.
NONDETERMINISTIC = {
    "rand", "random", "randn", "uuid", "shuffle", "current_date", "current_timestamp",
    "now", "localtimestamp", "curdate", "current_time", "localtime", "unix_timestamp", "monotonically_increasing_id",
    "spark_partition_id", "input_file_name", "current_user", "user", "session_user",
    "current_catalog", "current_database", "current_schema", "version", "reflect", "java_method",
    "try_reflect", "randstr", "uniform", "current_timezone", "aes_encrypt",
}
APPROX_TOP_K = {
    "approx_top_k", "approx_top_k_accumulate", "approx_top_k_combine", "approx_top_k_estimate",
}


def load(path):
    return [json.loads(line) for line in open(path)]


def split_top_level(text):
    parts = []
    start = 0
    depth = 0
    quote = None
    escaped = False
    for index, character in enumerate(text):
        if quote is not None:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == quote:
                quote = None
            continue
        if character in ("'", '"'):
            quote = character
        elif character in "{[(":
            depth += 1
        elif character in "}])":
            depth -= 1
            if depth < 0:
                return None
        elif character == "," and depth == 0:
            parts.append(text[start:index].strip())
            start = index + 1
    if depth != 0 or quote is not None:
        return None
    parts.append(text[start:].strip())
    return parts


def approx_top_k_groups(value):
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not (value.startswith("[") and value.endswith("]")):
        return None
    body = value[1:-1].strip()
    if not body:
        return ()
    entries = split_top_level(body)
    if entries is None:
        return None
    groups = []
    for entry in entries:
        if not (entry.startswith("{") and entry.endswith("}")):
            return None
        fields = split_top_level(entry[1:-1])
        if fields is None or len(fields) != 2 or not re.fullmatch(r"-?\d+", fields[1]):
            return None
        item = fields[0]
        count = int(fields[1])
        if groups and groups[-1][0] == count:
            groups[-1][1].append(item)
        else:
            groups.append([count, [item]])
    return tuple((count, tuple(sorted(items))) for count, items in groups)


def canonical_top_k_rows(rows):
    canonical = []
    for row in rows:
        values = []
        for value in row:
            groups = approx_top_k_groups(value)
            values.append(("top_k", groups) if groups is not None else ("raw", value))
        canonical.append(tuple(values))
    return canonical


def row_key(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":"))


def rows_match(function, sql, expected, actual):
    if expected == actual:
        return True
    ordered = re.search(r"\border\s+by\b", sql, re.IGNORECASE) is not None
    if function in APPROX_TOP_K:
        expected_top_k = canonical_top_k_rows(expected)
        actual_top_k = canonical_top_k_rows(actual)
        if ordered:
            return expected_top_k == actual_top_k
        return sorted(expected_top_k, key=row_key) == sorted(actual_top_k, key=row_key)
    if ordered:
        return False
    return sorted(expected, key=row_key) == sorted(actual, key=row_key)


def is_nondeterministic(function, sql):
    if function in NONDETERMINISTIC:
        return True
    return function == "mode" and re.search(
        r"\bmode\s*\([^()]*,\s*false\s*\)", sql, re.IGNORECASE
    ) is not None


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
    elif not rows_match(function, example["sql"], expected["rows"], actual["rows"]):
        outcome = "nondeterministic" if is_nondeterministic(function, example["sql"]) else "value_mismatch"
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
