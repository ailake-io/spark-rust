use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Result types and values from Spark 4.3.0 `spark-sql`.
#[tokio::test]
async fn result_types_match_spark() {
    let cases = [
        ("round(2.5, 0)", "decimal(2,0)", "3"),
        ("round(123.456, -1)", "decimal(4,0)", "120"),
        ("round(2.5, 3)", "decimal(3,1)", "2.5"),
        ("MOD(2, 1.8)", "decimal(2,1)", "0.2"),
        ("2 % 1.8", "decimal(2,1)", "0.2"),
        ("rint(12.3456)", "double", "12.0"),
        ("zeroifnull(NULL)", "int", "0"),
        ("regexp_count('ab', 'a')", "int", "1"),
        ("ntile(2) OVER (ORDER BY 1)", "int", "1"),
    ];
    let session = NativeSession::new();
    for (expression, expected_type, expected) in cases {
        let batches = session
            .sql(&format!(
                "SELECT typeof(v), v FROM (SELECT {expression} AS v)"
            ))
            .await
            .unwrap_or_else(|error| panic!("{expression}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{expression}: {error}"));
        let data_type = array_value_to_string(batches[0].column(0), 0).unwrap();
        let value = array_value_to_string(batches[0].column(1), 0).unwrap();
        assert_eq!(
            (data_type.as_str(), value.as_str()),
            (expected_type, expected),
            "{expression}"
        );
    }
}
