use datafusion::arrow::array::{Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn zip_with_pads_unequal_arrays_and_preserves_null_and_empty_inputs() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                zip_with(array(CAST(1 AS INT), CAST(NULL AS INT), CAST(3 AS INT)), array(CAST(10 AS INT), CAST(20 AS INT)), (l, r) -> coalesce(l, CAST(-1 AS INT)) + coalesce(r, CAST(-2 AS INT))) AS left_longer, \
                zip_with(array(CAST(4 AS INT)), array(CAST(5 AS INT), CAST(6 AS INT)), (l, r) -> coalesce(l, CAST(0 AS INT)) + coalesce(r, CAST(0 AS INT))) AS right_longer, \
                zip_with(CAST(NULL AS ARRAY<INT>), array(CAST(7 AS INT)), (l, r) -> coalesce(l, CAST(0 AS INT)) + coalesce(r, CAST(0 AS INT))) AS null_input, \
                zip_with(CAST(array() AS ARRAY<INT>), array(CAST(8 AS INT)), (l, r) -> coalesce(l, CAST(0 AS INT)) + coalesce(r, CAST(0 AS INT))) AS empty_input",
        )
        .await
        .expect("zip_with should plan")
        .collect()
        .await
        .expect("zip_with should execute");

    let batch = &batches[0];
    let left_longer = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("zip_with should return an array");
    assert_eq!(left_longer.values().data_type(), &DataType::Int32);
    let left_values = left_longer
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(left_values.value(0), 11);
    assert_eq!(left_values.value(1), 19);
    assert_eq!(left_values.value(2), 1);

    let right_longer = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("zip_with should return an array");
    let right_values = right_longer
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(right_values.value(0), 9);
    assert_eq!(right_values.value(1), 6);

    let null_input = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("zip_with should retain its array result type for NULL input");
    assert!(null_input.is_null(0));

    let empty_input = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("zip_with should return an array for empty input");
    assert_eq!(empty_input.value_length(0), 1);
    let empty_values = empty_input
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(empty_values.value(0), 8);
}

#[tokio::test]
async fn zip_with_supports_nested_arrays_and_nested_lambda_evaluation() {
    let batches = NativeSession::new()
        .sql(
            "SELECT zip_with(\
                array(array(CAST(1 AS INT), CAST(2 AS INT)), array(CAST(3 AS INT))), \
                array(array(CAST(10 AS INT)), array(CAST(20 AS INT), CAST(30 AS INT))), \
                (a, b) -> zip_with(a, b, (l, r) -> coalesce(l, CAST(0 AS INT)) + coalesce(r, CAST(0 AS INT)))\
            ) AS nested_result",
        )
        .await
        .expect("nested zip_with should plan")
        .collect()
        .await
        .expect("nested zip_with should execute");

    let outer = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("outer zip_with should return an array");
    assert!(matches!(outer.values().data_type(), DataType::List(_)));
    let inner = outer
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("outer elements should be arrays");
    let values = inner
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(inner.value_length(0), 2);
    assert_eq!(inner.value_length(1), 2);
    assert_eq!(values.value(0), 11);
    assert_eq!(values.value(1), 2);
    assert_eq!(values.value(2), 23);
    assert_eq!(values.value(3), 30);
}
