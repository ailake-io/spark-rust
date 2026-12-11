use datafusion::arrow::array::{Array, Float64Array, Int32Array, StringArray};
use datafusion::common::ScalarValue;
use engine_sql::NativeSession;

fn string_value(array: &dyn Array) -> String {
    match ScalarValue::try_from_array(array, 0).expect("string scalar") {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value,
        value => panic!("expected string, received {value:?}"),
    }
}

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

#[tokio::test]
async fn mode_counts_signed_zeroes_as_the_same_float_key() {
    let batches = NativeSession::new()
        .sql(
            "SELECT mode(value, true) AS mode_value \
             FROM VALUES \
                (CAST('-0.0' AS DOUBLE)), (CAST(0.0 AS DOUBLE)), \
                (CAST(5.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) AS t(value)",
        )
        .await
        .expect("floating mode SQL should plan")
        .collect()
        .await
        .expect("floating mode SQL should execute");

    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("mode should preserve the input DOUBLE type");
    assert_eq!(value.value(0), 0.0);
    assert!(!value.value(0).is_sign_negative());
}

#[tokio::test]
async fn mode_uses_spark_order_when_nan_ties_with_a_number() {
    let batches = NativeSession::new()
        .sql(
            "SELECT mode(value, true) AS mode_value \
             FROM VALUES \
                (CAST('NaN' AS DOUBLE)), (CAST('NaN' AS DOUBLE)), \
                (CAST(5.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) AS t(value)",
        )
        .await
        .expect("NaN mode SQL should plan")
        .collect()
        .await
        .expect("NaN mode SQL should execute");

    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("mode should preserve the input DOUBLE type");
    // Spark considers NaN greater than finite numbers; deterministic mode picks
    // the lowest tied value, so 5.0 wins over NaN.
    assert_eq!(value.value(0), 5.0);
}

#[tokio::test]
async fn mode_preserves_month_interval_type_and_string_format() {
    let query = NativeSession::new()
        .sql(
            "SELECT typeof(c0), CAST(c0 AS STRING) FROM ( \
                SELECT mode(value) FROM VALUES \
                    (INTERVAL '0' MONTH), (INTERVAL '10' MONTH), (INTERVAL '10' MONTH) AS t(value) \
            ) AS t(c0)",
        )
        .await
        .expect("interval mode SQL should plan");
    let batches = query
        .collect()
        .await
        .expect("interval mode SQL should execute");
    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0)), "interval month");
    assert_eq!(string_value(batch.column(1)), "INTERVAL '10' MONTH");
}
