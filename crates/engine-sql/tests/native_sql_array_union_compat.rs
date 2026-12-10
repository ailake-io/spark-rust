use datafusion::arrow::array::{Array, Float64Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_union_preserves_first_occurrence_order_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_union(\
                    array(CAST(1 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)), \
                    array(CAST(2 AS INT), CAST(NULL AS INT), CAST(3 AS INT))\
                ) AS values, \
                array_union(CAST(NULL AS ARRAY<INT>), array(CAST(1 AS INT))) AS null_array",
        )
        .await
        .expect("array_union should plan")
        .collect()
        .await
        .expect("array_union should execute");

    let batch = &batches[0];
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_union returns ARRAY")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(values.len(), 4);
    assert_eq!(values.value(0), 1);
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 2);
    assert_eq!(values.value(3), 3);
    assert!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_union returns ARRAY")
            .is_null(0)
    );
}

#[tokio::test]
async fn array_union_widens_decimal_and_double_to_double() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_union(\
                array(CAST(1.1 AS DECIMAL(3, 1)), CAST(NULL AS DECIMAL(3, 1))), \
                array(CAST(2.2 AS DOUBLE), CAST(NULL AS DOUBLE))\
            ) AS values",
        )
        .await
        .expect("Spark widens DECIMAL and DOUBLE arrays to ARRAY<DOUBLE>")
        .collect()
        .await
        .expect("array_union should execute after type widening");

    let batch = &batches[0];
    assert!(
        matches!(batch.column(0).data_type(), DataType::List(field) if field.data_type() == &DataType::Float64)
    );
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_union returns ARRAY")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("Spark common array element type is DOUBLE");
    assert_eq!(values.len(), 3);
    assert_eq!(values.value(0), 1.1);
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 2.2);
}
