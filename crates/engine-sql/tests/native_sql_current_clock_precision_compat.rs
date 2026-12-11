use datafusion::common::ScalarValue;
use engine_sql::NativeSession;

fn string_value(column: &dyn datafusion::arrow::array::Array) -> String {
    match ScalarValue::try_from_array(column, 0).expect("read string scalar") {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value,
        value => panic!("expected string, received {value:?}"),
    }
}

#[tokio::test]
async fn current_time_precision_survives_subquery_typeof() {
    let direct = NativeSession::new()
        .sql("SELECT current_time(2) AS c0")
        .await
        .expect("direct current time query should plan");
    let direct_schema = direct.arrow_schema();
    assert_eq!(
        direct_schema
            .field(0)
            .metadata()
            .get("spark.time.precision")
            .map(String::as_str),
        Some("2")
    );

    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(current_time(2)), typeof(c0), CAST(c0 AS STRING), typeof(c1), CAST(c1 AS STRING) FROM ( \
                SELECT current_time(1 + 1), localtime(1 + 1) \
            ) AS t(c0, c1)",
        )
        .await
        .expect("current time precision query should plan")
        .collect()
        .await
        .expect("current time precision query should execute");

    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0)), "time(2)");
    assert_eq!(string_value(batch.column(1)), "time(2)");
    assert_eq!(string_value(batch.column(3)), "time(2)");
    for column in [batch.column(2), batch.column(4)] {
        let value = string_value(column);
        let fractional_digits = value
            .split_once('.')
            .map(|(_, fraction)| fraction.len())
            .unwrap_or(0);
        assert!(
            fractional_digits <= 2,
            "TIME(2) text had {fractional_digits} digits: {value}"
        );
    }
}
