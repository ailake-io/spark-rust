use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// `TRIM(side FROM str)` without trim characters, next to the forms that
/// already worked. Expected values come from Spark 4.3.0's own examples.
#[tokio::test]
async fn trim_side_from_matches_spark() {
    let cases = [
        ("trim(BOTH FROM '    SparkSQL   ')", "SparkSQL"),
        ("trim(LEADING FROM '    SparkSQL   ')", "SparkSQL   "),
        ("trim(TRAILING FROM '    SparkSQL   ')", "    SparkSQL"),
        ("trim(both from concat('  a', ' '))", "a"),
        ("trim('SL' FROM 'SSparkSQLS')", "parkSQ"),
        ("trim(BOTH 'SL' FROM 'SSparkSQLS')", "parkSQ"),
        ("trim(LEADING 'SL' FROM 'SSparkSQLS')", "parkSQLS"),
        ("trim(TRAILING 'SL' FROM 'SSparkSQLS')", "SSparkSQ"),
        // Two-argument calls take the trim characters first.
        ("trim('x', 'xxhixx')", "hi"),
        ("ltrim('x', 'xxhixx')", "hixx"),
        ("rtrim('x', 'xxhixx')", "xxhi"),
        ("ltrim('xxhixx', 'x')", ""),
        ("btrim('xxhixx', 'x')", "hi"),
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

#[tokio::test]
async fn trim_side_from_survives_sql_rewrites() {
    // typeof() makes the engine print and re-parse the SQL text.
    let batches = NativeSession::new()
        .sql("SELECT typeof(c0), c0 FROM (SELECT trim(LEADING FROM '  x ')) AS t(c0)")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    assert_eq!(
        array_value_to_string(batches[0].column(1), 0).unwrap(),
        "x "
    );
}
