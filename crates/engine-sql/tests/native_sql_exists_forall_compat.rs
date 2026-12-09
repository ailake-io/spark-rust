use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_any_match_direct_lambda_smoke() {
    let batches = NativeSession::new()
        .sql("SELECT array_any_match(array(2, 3), x -> x % 2 = 0)")
        .await
        .expect("array_any_match should plan")
        .collect()
        .await
        .expect("array_any_match should execute");
    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(value.value(0));
}

#[tokio::test]
async fn exists_lambda_matches_spark_three_valued_logic() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                exists(array(2, 3), x -> x % 2 = 0) AS exists_true, \
                exists(array(1, 3), x -> x % 2 = 0) AS exists_false, \
                exists(array(1, CAST(NULL AS INT), 3), x -> x % 2 = 0) AS exists_unknown, \
                exists(array(0, CAST(NULL AS INT), 2), x -> x IS NULL) AS exists_null_member, \
                exists(array(0, 1), (x, i) -> x = i) AS exists_index_lambda, \
                exists(CAST(array() AS ARRAY<INT>), x -> x > 0) AS exists_empty, \
                exists(CAST(NULL AS ARRAY<INT>), x -> x > 0) AS exists_null_array",
        )
        .await
        .expect("exists/forall should plan")
        .collect()
        .await
        .expect("exists/forall should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("exists/forall should return BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(values[0].value(0));
    assert!(!values[1].value(0));
    assert!(values[2].is_null(0));
    assert!(values[3].value(0));
    assert!(values[4].value(0));
    assert!(!values[5].value(0));
    assert!(values[6].is_null(0));
}

#[tokio::test]
async fn exists_subquery_is_preserved() {
    let batches = NativeSession::new()
        .sql("SELECT EXISTS (SELECT 1)")
        .await
        .expect("EXISTS subquery should remain SQL subquery")
        .collect()
        .await
        .expect("EXISTS subquery should execute");
    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(value.value(0));
}
