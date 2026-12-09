use datafusion::arrow::array::{Array, Float64Array, Int32Array, ListArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn sort_array_matches_spark_null_order_and_nan_ordering() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                sort_array(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)), true) AS ascending, \
                sort_array(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)), false) AS descending, \
                sort_array(array(CAST('NaN' AS DOUBLE), 1.0), true) AS nan_order, \
                sort_array(CAST(NULL AS ARRAY<INT>)) AS null_array",
        )
        .await
        .expect("sort_array should plan")
        .collect()
        .await
        .expect("sort_array should execute");

    let batch = &batches[0];
    let ascending = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("sort_array returns ARRAY")
        .value(0);
    let ascending = ascending
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert!(ascending.is_null(0));
    assert_eq!(ascending.value(1), 1);
    assert_eq!(ascending.value(2), 2);
    assert_eq!(ascending.value(3), 3);

    let descending = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("sort_array returns ARRAY")
        .value(0);
    let descending = descending
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(descending.value(0), 3);
    assert_eq!(descending.value(1), 2);
    assert_eq!(descending.value(2), 1);
    assert!(descending.is_null(3));

    let nan_order = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("sort_array returns ARRAY")
        .value(0);
    let nan_order = nan_order
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("DOUBLE array");
    assert_eq!(nan_order.value(0), 1.0);
    assert!(nan_order.value(1).is_nan());
    assert!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("sort_array returns ARRAY")
            .is_null(0)
    );
}
