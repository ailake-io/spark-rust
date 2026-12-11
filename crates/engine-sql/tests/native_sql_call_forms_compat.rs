use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn rows(sql: &str) -> Vec<Vec<String>> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "NULL".into()
                        } else {
                            array_value_to_string(column, row).unwrap()
                        }
                    })
                    .collect(),
            );
        }
    }
    rows
}

/// Spark call forms. Expected values come from Spark 4.3.0's own examples.
#[tokio::test]
async fn spark_call_forms_match_spark() {
    let cases: [(&str, &[&[&str]]); 17] = [
        (
            "SELECT a, b, dense_rank(b) OVER (PARTITION BY a ORDER BY b) FROM VALUES \
             ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) tab(a, b) ORDER BY a, b",
            &[
                &["A1", "1", "1"],
                &["A1", "1", "1"],
                &["A1", "2", "2"],
                &["A2", "3", "1"],
            ],
        ),
        (
            "SELECT a, b, rank(b) OVER (PARTITION BY a ORDER BY b) FROM VALUES \
             ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) tab(a, b) ORDER BY a, b",
            &[
                &["A1", "1", "1"],
                &["A1", "1", "1"],
                &["A1", "2", "3"],
                &["A2", "3", "1"],
            ],
        ),
        (
            "SELECT first_value(col, true) FROM VALUES (NULL), (5), (20) AS tab(col)",
            &[&["5"]],
        ),
        (
            "SELECT last_value(col, true) FROM VALUES (10), (5), (NULL) AS tab(col)",
            &[&["5"]],
        ),
        (
            "SELECT decode(2, 1, 'Southlake', 2, 'San Francisco', 3, 'New Jersey', 4, \
             'Seattle', 'Non domestic')",
            &[&["San Francisco"]],
        ),
        (
            "SELECT decode(6, 1, 'Southlake', 2, 'San Francisco', 3, 'New Jersey', 4, \
             'Seattle', 'Non domestic')",
            &[&["Non domestic"]],
        ),
        (
            "SELECT decode(6, 1, 'Southlake', 2, 'San Francisco')",
            &[&["NULL"]],
        ),
        (
            "SELECT decode(null, 6, 'Spark', NULL, 'SQL', 4, 'rocks')",
            &[&["SQL"]],
        ),
        (
            "SELECT decode(encode('abc', 'utf-8'), 'utf-8')",
            &[&["abc"]],
        ),
        (
            "SELECT explode(collection => array(10, 20))",
            &[&["10"], &["20"]],
        ),
        (
            "SELECT posexplode(collection => array(10, 20))",
            &[&["0", "10"], &["1", "20"]],
        ),
        ("SELECT * FROM range(0, 4, 2)", &[&["0"], &["2"]]),
        (
            "SELECT '\\\\abc' AS S, S like r'\\\\abc', S like '\\\\\\\\abc'",
            &[&["\\abc", "true", "true"]],
        ),
        (
            "SELECT '%SystemDrive%/Users/John' like '/%SystemDrive/%//Users%' ESCAPE '/'",
            &[&["true"]],
        ),
        (
            "SELECT inline(input => array(struct(1, 'a'), struct(2, 'b')))",
            &[&["1", "a"], &["2", "b"]],
        ),
        ("SELECT stack(2, 1, 2, 3)", &[&["1", "2"], &["3", "NULL"]]),
        (
            "SELECT json_tuple('{\"a\":1, \"b\":2}', 'a', 'b')",
            &[&["1", "2"]],
        ),
    ];
    for (sql, expected) in cases {
        let expected = expected
            .iter()
            .map(|row| {
                row.iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(rows(sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn struct_field_names_match_spark() {
    let types =
        rows("SELECT typeof(struct(1, 2, 3)), typeof(struct(a, 'x')) FROM VALUES (1) t(a)").await;
    assert_eq!(
        types,
        vec![vec![
            "struct<col1:int,col2:int,col3:int>".to_string(),
            "struct<a:int,col2:string>".to_string(),
        ]]
    );
}

#[tokio::test]
async fn chained_lateral_aliases_do_not_expand_exponentially() {
    let mut items = vec!["'ab' AS a0".to_string()];
    for index in 1..40 {
        items.push(format!(
            "concat(a{prev}, a{prev}) AS a{index}",
            prev = index - 1
        ));
    }
    let sql = format!("SELECT {}", items.join(", "));
    let started = std::time::Instant::now();
    let _ = NativeSession::new().sql(&sql).await;
    assert!(started.elapsed() < std::time::Duration::from_secs(20));
}

#[tokio::test]
async fn like_and_rlike_keep_names_inside_subqueries() {
    let result =
        rows("SELECT c0, c1 FROM (SELECT 'ab' LIKE 'a%', 'ab' RLIKE '^a') AS t(c0, c1)").await;
    assert_eq!(result, vec![vec!["true".to_string(), "true".to_string()]]);
}

#[tokio::test]
async fn rlike_and_regexp_operators_match_spark() {
    let result = rows("SELECT 'ab' RLIKE '^a', 'ab' REGEXP 'b$', 'ab' NOT RLIKE 'z'").await;
    assert_eq!(result, vec![vec!["true".to_string(); 3]]);
}
