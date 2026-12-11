use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark unescapes string literals (`escapedStringLiterals=false`) and keeps
/// `r'...'` raw. Expected values come from Spark 4.3.0 `spark-sql`.
#[tokio::test]
async fn string_literal_escapes_match_spark() {
    let cases = [
        (r"'\d'", "d"),
        (r"length('\d')", "1"),
        (r"length('a\nb')", "3"),
        (r"length('\\')", "1"),
        (r"length(r'\d')", "2"),
        (r"r'(\d+)'", r"(\d+)"),
        (r"length('\'')", "1"),
        (r#"length("x\"y")"#, "3"),
        (r"length('A')", "1"),
        (r"'A'", "A"),
        (r"length('\101')", "1"),
        (r"'a\tb' = concat('a', char(9), 'b')", "true"),
        (r"regexp_extract('100-200', r'(\d+)-(\d+)', 1)", "100"),
        (r"regexp_extract('100-200', '(\\d+)-(\\d+)', 2)", "200"),
    ];
    let select = cases
        .iter()
        .enumerate()
        .map(|(index, (expression, _))| format!("{expression} AS c{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let batches = NativeSession::new()
        .sql(&format!("SELECT {select}"))
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    for (index, (expression, expected)) in cases.iter().enumerate() {
        let value = array_value_to_string(batches[0].column(index), 0).unwrap();
        assert_eq!(value, *expected, "{expression}");
    }
}
