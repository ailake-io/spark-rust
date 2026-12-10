"""Extract `> SELECT ...` examples from `DESCRIBE FUNCTION EXTENDED` output.

Usage: python3 extract_examples.py describe.out > examples.jsonl
"""
import json
import re
import sys

lines = open(sys.argv[1]).read().split("\n")
function = None
index = 0
while index < len(lines):
    line = lines[index]
    match = re.match(r"^Function:\s*(.+)$", line)
    if match:
        function = match.group(1).strip()
    match = re.match(r"^\s*> (SELECT .*)$", line)
    if match and function:
        sql = match.group(1)
        while (
            not sql.rstrip().endswith(";")
            and index + 1 < len(lines)
            and lines[index + 1].strip()
            and not lines[index + 1].strip().startswith(">")
        ):
            index += 1
            sql += " " + lines[index].strip()
        print(json.dumps({"fn": function, "sql": sql.rstrip().rstrip(";")}))
    index += 1
