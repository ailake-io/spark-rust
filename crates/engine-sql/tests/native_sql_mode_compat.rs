use datafusion::arrow::array::{Array, Int32Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn mode_ignores_nulls_and_deterministic_ties_choose_lowest_value() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                mode(value) AS most_frequent, \
                mode(value, true) AS deterministic_tie \
             FROM VALUES (10), (10), (0), (-10), (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS t(value)",
        )
        .await
        .expect("mode SQL should plan")
        .collect()
        .await
        .expect("mode SQL should execute");

    let batch = &batches[0];
    let most_frequent = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve the input INT type");
    let deterministic_tie = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve the input INT type");
    assert_eq!(most_frequent.value(0), 10);
    assert_eq!(deterministic_tie.value(0), 10);

    let tied = NativeSession::new()
        .sql("SELECT mode(value, true) AS tie FROM VALUES (-10), (0), (10) AS t(value)")
        .await
        .expect("deterministic mode tie SQL should plan")
        .collect()
        .await
        .expect("deterministic mode tie SQL should execute");
    let tie = tied[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve the input INT type");
    assert_eq!(tie.value(0), -10);
}

#[tokio::test]
async fn mode_returns_null_for_all_null_and_empty_inputs() {
    let batches = NativeSession::new()
        .sql(
            "SELECT mode(value, true) AS all_null \
             FROM VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS t(value)",
        )
        .await
        .expect("all-NULL mode SQL should plan")
        .collect()
        .await
        .expect("all-NULL mode SQL should execute");
    let all_null = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve the input INT type");
    assert!(all_null.is_null(0));

    let empty = NativeSession::new()
        .sql(
            "SELECT mode(value, true) AS empty \
             FROM (SELECT CAST(NULL AS INT) AS value) AS t WHERE FALSE",
        )
        .await
        .expect("empty mode SQL should plan")
        .collect()
        .await
        .expect("empty mode SQL should execute");
    let empty_mode = empty[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve the input INT type");
    assert!(empty_mode.is_null(0));
}

#[tokio::test]
async fn deterministic_mode_uses_spark_binary_string_order_for_ties() {
    let batches = NativeSession::new()
        .sql("SELECT mode(value, true) AS tie FROM VALUES ('z'), ('a'), ('m') AS t(value)")
        .await
        .expect("string mode SQL should plan")
        .collect()
        .await
        .expect("string mode SQL should execute");
    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("mode should preserve the input STRING type");
    assert_eq!(value.value(0), "a");
}
