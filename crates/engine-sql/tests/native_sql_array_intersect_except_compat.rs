use datafusion::arrow::array::{Array, Int32Array, ListArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_intersect_and_except_preserve_spark_order_and_null_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_intersect(\
                    array(CAST(2 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)), \
                    array(CAST(1 AS INT), CAST(NULL AS INT), CAST(2 AS INT))\
                ) AS common, \
                array_except(\
                    array(CAST(2 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)), \
                    array(CAST(NULL AS INT), CAST(2 AS INT))\
                ) AS remaining, \
                array_intersect(CAST(NULL AS ARRAY<INT>), array(CAST(1 AS INT))) AS null_input",
        )
        .await
        .expect("array_intersect/except should plan")
        .collect()
        .await
        .expect("array_intersect/except should execute");

    let batch = &batches[0];
    let common = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_intersect returns ARRAY")
        .value(0);
    let common = common
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(common.len(), 3);
    assert_eq!(common.value(0), 2);
    assert!(common.is_null(1));
    assert_eq!(common.value(2), 1);

    let remaining = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_except returns ARRAY")
        .value(0);
    let remaining = remaining
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(remaining.values(), &[1]);
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_intersect returns ARRAY")
            .is_null(0)
    );
}
