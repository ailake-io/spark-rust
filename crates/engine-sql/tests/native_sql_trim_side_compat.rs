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
