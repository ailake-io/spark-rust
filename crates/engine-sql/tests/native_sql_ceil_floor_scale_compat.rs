use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// `ceil/floor(x, scale)`. Expected types and values come from Spark 4.3.0.
#[tokio::test]
async fn scaled_ceil_floor_match_spark() {
    let cases = [
        ("ceil(3.1411, 3)", "decimal(5,3)", "3.142"),
        ("ceil(3.1411, 5)", "decimal(6,4)", "3.1411"),
        ("ceil(3.1411, -3)", "decimal(4,0)", "1000"),
        ("ceil(123.45, -1)", "decimal(4,0)", "130"),
        ("ceil(5, -1)", "decimal(11,0)", "10"),
        ("ceil(3.14D, 1)", "decimal(17,1)", "3.2"),
        ("ceil(CAST(5 AS BIGINT), -2)", "decimal(21,0)", "100"),
        ("floor(-12.345, 1)", "decimal(4,1)", "-12.4"),
        ("floor(3.1411, -3)", "decimal(4,0)", "0"),
        ("ceiling(CAST(1 AS TINYINT), 0)", "decimal(4,0)", "1"),
        ("ceil(5)", "bigint", "5"),
        ("floor(-0.1)", "decimal(1,0)", "-1"),
    ];
    let session = NativeSession::new();
    for (expression, expected_type, expected) in cases {
        let batches = session
            .sql(&format!("SELECT typeof({expression}), {expression}"))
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

#[tokio::test]
async fn out_of_range_scale_is_an_error_not_a_panic() {
    let session = NativeSession::new();
    for sql in ["SELECT ceil(5, -100)", "SELECT floor(1.5, 100)"] {
        let result = match session.sql(sql).await {
            Ok(query) => query.collect().await.map(|_| ()),
            Err(error) => Err(error),
        };
        assert!(result.is_err(), "{sql}");
    }
}
