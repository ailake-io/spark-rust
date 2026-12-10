import csv, re, sys
rows = csv.DictReader(open(sys.argv[1]))
special = {'CASE WHEN': 'when', 'input [NOT] between': 'between'}
names = {'!=', '<>'}  # no FunctionRegistry, ausentes do CSV
for r in rows:
    s = r['signature']
    hit = next((v for k, v in special.items() if s.startswith(k)), None)
    if hit:
        names.add(hit); continue
    for part in s.split(', or '):
        part = part.strip()
        m = re.match(r'^([A-Za-z_][A-Za-z0-9_]*)\s*(\(|$)', part)
        if m:
            names.add(m.group(1).lower()); continue
        toks = part.split()
        op = toks[0] if len(toks) == 2 else toks[1]  # unary "~ expr" / binary "a op b"
        names.add(op.split('(')[0].lower())
out = ['//! Nomes de funções builtin do Spark SQL 4.3.0, gerados de',
       '//! `compat/spark-4.3.0/spark_sql_builtin.csv` por `tools/gen_spark_builtin_functions.py`.',
       '', 'pub(crate) const SPARK_BUILTIN_FUNCTIONS: &[&str] = &[']
out += [f'    "{n}",' for n in sorted(names)]
out.append('];')
print('\n'.join(out))
