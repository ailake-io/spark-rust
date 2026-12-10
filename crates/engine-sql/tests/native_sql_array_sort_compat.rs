use datafusion::arrow::array::{Array, Float64Array, Int32Array, ListArray, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_sort_orders_values_and_keeps_nulls_last() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_sort(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT))) AS values, \
                    array_sort(CAST(NULL AS ARRAY<INT>)) AS null_array, \
                    array_sort(CAST(array() AS ARRAY<INT>)) AS empty_array",
        )
        .await
        .expect("array_sort should plan")
        .collect()
        .await
        .expect("array_sort should execute");

    let batch = &batches[0];
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("INT array")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT elements");
    assert_eq!(values.len(), 4);
    assert_eq!(values.value(0), 1);
    assert_eq!(values.value(1), 2);
    assert_eq!(values.value(2), 3);
    assert!(values.is_null(3));
    assert!(batch.column(1).is_null(0));
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value_length(0),
        0
    );
}

#[tokio::test]
async fn array_sort_orders_nan_after_finite_values() {
    let batches = NativeSession::new()
        .sql("SELECT array_sort(array(CAST('NaN' AS DOUBLE), CAST(2.0 AS DOUBLE), CAST(-1.0 AS DOUBLE)))")
        .await
        .expect("array_sort should plan")
        .collect()
        .await
        .expect("array_sort should execute");
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("DOUBLE array")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("DOUBLE elements");
    assert_eq!(values.value(0), -1.0);
    assert_eq!(values.value(1), 2.0);
    assert!(values.value(2).is_nan());
}

#[tokio::test]
async fn array_sort_uses_comparator_and_propagates_null_comparator_result_as_error() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_sort(array('bc', 'ab', 'dc'), \
                    (left, right) -> CASE WHEN left IS NULL AND right IS NULL THEN CAST(0 AS INT) \
                    WHEN left IS NULL THEN CAST(-1 AS INT) WHEN right IS NULL THEN CAST(1 AS INT) \
                    WHEN left < right THEN CAST(1 AS INT) WHEN left > right THEN CAST(-1 AS INT) \
                    ELSE CAST(0 AS INT) END) AS reversed",
        )
        .await
        .expect("comparator array_sort should plan")
        .collect()
        .await
        .expect("comparator array_sort should execute");
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("STRING array")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING elements");
    assert_eq!(values.value(0), "dc");
    assert_eq!(values.value(1), "bc");
    assert_eq!(values.value(2), "ab");

    let error = NativeSession::new()
        .sql("SELECT array_sort(array(2, 1), (left, right) -> CAST(NULL AS INT))")
        .await
        .expect("NULL comparator result is a runtime error after planning")
        .collect()
        .await
        .expect_err("Spark fails when comparator returns NULL");
    assert!(format!("{error:#}").contains("array_sort comparator returned NULL"));
}

#[tokio::test]
async fn array_sort_comparator_controls_null_element_order() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_sort(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT)), \
                (left, right) -> CASE WHEN left IS NULL AND right IS NULL THEN CAST(0 AS INT) \
                WHEN left IS NULL THEN CAST(-1 AS INT) WHEN right IS NULL THEN CAST(1 AS INT) \
                WHEN left < right THEN CAST(-1 AS INT) WHEN left > right THEN CAST(1 AS INT) \
                ELSE CAST(0 AS INT) END) AS sorted",
        )
        .await
        .expect("custom null-aware comparator should plan")
        .collect()
        .await
        .expect("comparator should receive NULL array elements");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_sort should return ARRAY")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array_sort should preserve INT elements");
    assert!(values.is_null(0));
    assert_eq!(values.value(1), 1);
    assert_eq!(values.value(2), 3);
}
