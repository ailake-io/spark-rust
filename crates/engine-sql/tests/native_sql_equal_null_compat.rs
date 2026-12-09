use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn equal_null_is_non_nullable_and_compares_after_spark_coercion() {
    let batches = NativeSession::new()
        .sql(
            "SELECT equal_null(CAST(NULL AS INT), CAST(NULL AS INT)) AS both_null, \
                    equal_null(CAST(NULL AS INT), 1) AS one_null, \
                    equal_null(1, CAST(1 AS DOUBLE)) AS coerced_equal, \
                    equal_null(1, 2) AS different",
        )
        .await
        .expect("equal_null should plan")
        .collect()
        .await
        .expect("equal_null should execute");

    let batch = &batches[0];
    for (index, expected) in [true, false, true, false].into_iter().enumerate() {
        let result = batch
            .column(index)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("equal_null returns BOOLEAN");
        assert_eq!(result.null_count(), 0);
        assert_eq!(result.value(0), expected);
    }
}
