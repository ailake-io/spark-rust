use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn forall_matches_spark_null_empty_and_index_lambda_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                forall(array(2, 4), x -> x % 2 = 0) AS all_true, \
                forall(array(1, CAST(NULL AS INT), 3), x -> x % 2 = 0) AS false_dominates_null, \
                forall(array(2, CAST(NULL AS INT), 4), x -> x % 2 = 0) AS unknown, \
                forall(array(0, 1), (x, i) -> x = i) AS index_lambda, \
                forall(CAST(array() AS ARRAY<INT>), x -> x > 0) AS empty, \
                forall(CAST(NULL AS ARRAY<INT>), x -> x > 0) AS null_array",
        )
        .await
        .expect("forall should plan")
        .collect()
        .await
        .expect("forall should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("forall should return BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(values[0].value(0));
    assert!(!values[1].value(0));
    assert!(values[2].is_null(0));
    assert!(values[3].value(0));
    assert!(values[4].value(0));
    assert!(values[5].is_null(0));
}
