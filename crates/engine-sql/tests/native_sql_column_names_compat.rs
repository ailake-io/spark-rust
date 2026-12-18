//! Output column names of unaliased SELECT items, from Spark 4.3.0
//! (`spark.sql(q).columns`). Spark also allows duplicate output names
//! (`count(*), count(1)`); DataFusion does not, so cases avoid them.

use engine_sql::NativeSession;

const CASES: &[(&str, &[&str])] = &[
    (
        r#"SELECT id > 3, id + 1, id - 1, id * 2, id / 2, id % 2, -id, NOT (id > 1) FROM range(3)"#,
        &[
            r#"(id > 3)"#,
            r#"(id + 1)"#,
            r#"(id - 1)"#,
            r#"(id * 2)"#,
            r#"(id / 2)"#,
            r#"(id % 2)"#,
            r#"(- id)"#,
            r#"(NOT (id > 1))"#,
        ],
    ),
    (
        r#"SELECT upper('a'), lower(name), concat('a', name, 'b'), substr(name, 1, 2) FROM (SELECT 'x' AS name)"#,
        &[
            r#"upper(a)"#,
            r#"lower(name)"#,
            r#"concat(a, name, b)"#,
            r#"substr(name, 1, 2)"#,
        ],
    ),
    (
        r#"SELECT count(*), count(id), sum(id), avg(id), max(id), min(id), count(DISTINCT id) FROM range(3)"#,
        &[
            r#"count(1)"#,
            r#"count(id)"#,
            r#"sum(id)"#,
            r#"avg(id)"#,
            r#"max(id)"#,
            r#"min(id)"#,
            r#"count(DISTINCT id)"#,
        ],
    ),
    (
        r#"SELECT 1, 'a', 1.5, true, NULL, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00', X'0A'"#,
        &[
            r#"1"#,
            r#"a"#,
            r#"1.5"#,
            r#"true"#,
            r#"NULL"#,
            r#"DATE '2024-01-01'"#,
            r#"TIMESTAMP '2024-01-01 00:00:00'"#,
            r#"X'0A'"#,
        ],
    ),
    (
        r#"SELECT CAST(id AS STRING), id IS NULL, id IS NOT NULL, id IN (1, 2), id BETWEEN 1 AND 2 FROM range(3)"#,
        &[
            r#"id"#,
            r#"(id IS NULL)"#,
            r#"(id IS NOT NULL)"#,
            r#"(id IN (1, 2))"#,
            r#"((id >= 1) AND (id <= 2))"#,
        ],
    ),
    (
        r#"SELECT CASE WHEN id > 1 THEN 'a' ELSE 'b' END, CASE id WHEN 1 THEN 'x' END, coalesce(id, 0), if(id > 1, 1, 2) FROM range(3)"#,
        &[
            r#"CASE WHEN (id > 1) THEN a ELSE b END"#,
            r#"CASE WHEN (id = 1) THEN x END"#,
            r#"coalesce(id, 0)"#,
            r#"(IF((id > 1), 1, 2))"#,
        ],
    ),
    (
        r#"SELECT abs(id + 1), round(id / 3, 2), sqrt(id), pow(id, 2), id = 1, id <> 1, id >= 1, id <=> 1 FROM range(3)"#,
        &[
            r#"abs((id + 1))"#,
            r#"round((id / 3), 2)"#,
            r#"SQRT(id)"#,
            r#"pow(id, 2)"#,
            r#"(id = 1)"#,
            r#"(NOT (id = 1))"#,
            r#"(id >= 1)"#,
            r#"(id <=> 1)"#,
        ],
    ),
    (
        r#"SELECT array(1, 2), map('a', 1), struct(1 AS a, 2), named_struct('x', 1), array(1,2)[0], map('a',1)['a'] FROM range(1)"#,
        &[
            r#"array(1, 2)"#,
            r#"map(a, 1)"#,
            r#"struct(1 AS a, 2)"#,
            r#"named_struct(x, 1)"#,
            r#"array(1, 2)[0]"#,
            r#"map(a, 1)[a]"#,
        ],
    ),
    (
        r#"SELECT date_add(DATE '2024-01-01', 1), current_date(), year(DATE '2024-01-01'), to_date('2024-01-01'), date_format(DATE '2024-01-01', 'yyyy') FROM range(1)"#,
        &[
            r#"date_add(DATE '2024-01-01', 1)"#,
            r#"current_date()"#,
            r#"year(DATE '2024-01-01')"#,
            r#"to_date(2024-01-01)"#,
            r#"date_format(DATE '2024-01-01', yyyy)"#,
        ],
    ),
    (
        r#"SELECT row_number() OVER (ORDER BY id), rank() OVER (PARTITION BY id ORDER BY id), sum(id) OVER () FROM range(3)"#,
        &[
            r#"row_number() OVER (ORDER BY id ASC NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"#,
            r#"RANK() OVER (PARTITION BY id ORDER BY id ASC NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"#,
            r#"sum(id) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"#,
        ],
    ),
    (
        r#"SELECT explode(array(1,2)), lit FROM (SELECT 1 AS lit)"#,
        &[r#"col"#, r#"lit"#],
    ),
    (
        r#"SELECT a.id + b.id, a.id FROM range(2) a JOIN range(2) b ON a.id = b.id"#,
        &[r#"(id + id)"#, r#"id"#],
    ),
    (
        r#"SELECT first(id), collect_list(id), percentile_approx(id, 0.5), stddev(id), id FROM range(3) GROUP BY id"#,
        &[
            r#"first(id)"#,
            r#"collect_list(id)"#,
            r#"percentile_approx(id, 0.5, 10000)"#,
            r#"stddev(id)"#,
            r#"id"#,
        ],
    ),
    (
        r#"SELECT length('abc'), trim(' a '), regexp_replace('abc', 'b', 'x'), split('a,b', ','), 'a' LIKE 'a%', 'a' RLIKE 'a'"#,
        &[
            r#"length(abc)"#,
            r#"trim( a )"#,
            r#"regexp_replace(abc, b, x, 1)"#,
            r#"split(a,b, ,, -1)"#,
            r#"a LIKE a%"#,
            r#"RLIKE(a, a)"#,
        ],
    ),
];

#[tokio::test]
async fn unaliased_columns_are_named_like_spark() {
    let session = NativeSession::new();
    let mut failures = Vec::new();
    for (sql, expected) in CASES {
        let names = match session.sql(sql).await {
            Ok(query) => query
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
            Err(e) => vec![format!("ERROR {e}")],
        };
        if names != *expected {
            failures.push(format!(
                "{sql}\n  spark:  {expected:?}\n  engine: {names:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
