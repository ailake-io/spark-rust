use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn arrays_overlap_matches_spark_intersection_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                arrays_overlap(array(1, 2, 3), array(3, 4)) AS overlap, \
                arrays_overlap(array(1, 2), array(3, 4)) AS disjoint, \
                arrays_overlap(array(CAST(NULL AS INT), 2), array(3, 4)) AS null_element, \
                arrays_overlap(CAST(array() AS ARRAY<INT>), array(CAST(NULL AS INT))) AS empty, \
                arrays_overlap(CAST(NULL AS ARRAY<INT>), array(1)) AS null_array, \
                arrays_overlap(array(CAST('NaN' AS DOUBLE)), array(CAST('NaN' AS DOUBLE))) AS nan_equal, \
                arrays_overlap(array(CAST(1 AS INT)), array(CAST(1 AS BIGINT))) AS coercion",
        )
        .await
        .expect("arrays_overlap should plan")
        .collect()
        .await
        .expect("arrays_overlap should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("arrays_overlap returns BOOLEAN");
    assert!(result.value(0));
    assert!(
        !batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN result")
            .value(0)
    );
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN result")
            .is_null(0)
    );
    assert!(
        !batch
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN result")
            .value(0)
    );
    assert!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN result")
            .is_null(0)
    );
    assert!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN result")
            .value(0)
    );
    assert!(
        batch
            .column(6)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN result")
            .value(0)
    );
}
