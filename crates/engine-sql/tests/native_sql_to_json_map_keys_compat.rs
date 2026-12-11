use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark 4.3.0 writes non-string map keys with their `toString`.
#[tokio::test]
async fn to_json_stringifies_non_string_map_keys() {
    let batches = NativeSession::new()
        .sql(
            "SELECT to_json(map(named_struct('a', 1), named_struct('b', 2))), \
             to_json(map(1, 'a', 2, 'b'))",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    assert_eq!(
        array_value_to_string(batches[0].column(0), 0).unwrap(),
        r#"{"[1]":{"b":2}}"#
    );
    assert_eq!(
        array_value_to_string(batches[0].column(1), 0).unwrap(),
        r#"{"1":"a","2":"b"}"#
    );
}

/// A fraction width chrono cannot format (`SS` → %2f) used to panic.
#[tokio::test]
async fn to_json_rejects_unsupported_fraction_width_without_panicking() {
    let result = NativeSession::new()
        .sql(
            "SELECT to_json(named_struct('t', TIMESTAMP '2015-08-26 00:00:00'), \
             map('timestampFormat', 'yyyy SS'))",
        )
        .await
        .expect("query should plan")
        .collect()
        .await;
    assert!(result.is_err());
}
