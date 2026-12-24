use datafusion::arrow::array::{
    Array, Float64Array, Int32Array, Int64Array, ListArray, StringArray, StructArray,
};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_remove_matches_spark_duplicate_null_and_coercion_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_remove(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(NULL AS INT), CAST(3 AS INT)), CAST(3 AS INT)) AS repeated, \
                array_remove(array('a', 'b', 'a'), 'a') AS strings, \
                array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(2 AS BIGINT)) AS coerced, \
                array_remove(CAST(NULL AS ARRAY<INT>), CAST(1 AS INT)) AS null_array, \
                array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(NULL AS INT)) AS null_element",
        )
        .await
        .expect("array_remove should plan")
        .collect()
        .await
        .expect("array_remove should execute");

    let batch = &batches[0];
    let repeated = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_remove returns ARRAY")
        .value(0);
    let repeated = repeated
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(repeated.len(), 3);
    assert_eq!(repeated.value(0), 1);
    assert_eq!(repeated.value(1), 2);
    assert!(repeated.is_null(2));

    let strings = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_remove returns ARRAY")
        .value(0);
    let strings = strings
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING array");
    assert_eq!(strings.len(), 1);
    assert_eq!(strings.value(0), "b");

    let coerced = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_remove returns ARRAY")
        .value(0);
    let coerced = coerced
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("coercion widens the array element type to BIGINT");
    assert_eq!(coerced.len(), 1);
    assert_eq!(coerced.value(0), 1);

    assert!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_remove returns ARRAY")
            .is_null(0)
    );
    assert!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_remove returns ARRAY")
            .is_null(0)
    );
}

#[tokio::test]
async fn array_remove_struct_uses_spark_float_equality() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_remove(\
                array(named_struct('x', CAST(-0.0 AS DOUBLE)), named_struct('x', CAST(1.0 AS DOUBLE))), \
                named_struct('x', CAST(0.0 AS DOUBLE))) AS remaining",
        )
        .await
        .expect("array_remove over structs should plan")
        .collect()
        .await
        .expect("array_remove over structs should execute");
    let list = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("struct array result should remain ARRAY");
    let remaining = list.value(0);
    let remaining = remaining
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("array elements should be STRUCT");
    assert_eq!(remaining.len(), 1);
    assert_eq!(
        remaining
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        1.0
    );
}
