use datafusion::arrow::array::{Array, NullArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn assert_true_returns_null_for_true_conditions() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT assert_true(true) AS default_message, assert_true(1 = 1, 'custom') AS custom_message")
        .await
        .expect("true assert_true expressions should plan")
        .collect()
        .await
        .expect("true assert_true expressions should execute");
    let batch = &batches[0];
    for column in batch.columns() {
        assert!(
            column.as_any().downcast_ref::<NullArray>().is_some(),
            "Spark assert_true returns NULL, got {:?}",
            column.data_type()
        );
        assert_eq!(column.len(), 1);
    }
}

#[tokio::test]
async fn assert_true_raises_default_custom_and_null_condition_errors() {
    let session = NativeSession::new();
    for (query, expected) in [
        (
            "SELECT assert_true(false)",
            "[USER_RAISED_EXCEPTION] 'false' is not true! SQLSTATE: P0001",
        ),
        ("SELECT assert_true(false, 'must hold')", "must hold"),
        (
            "SELECT assert_true(CAST(NULL AS BOOLEAN), 'null condition')",
            "null condition",
        ),
    ] {
        let error = session
            .sql(query)
            .await
            .expect("assert_true query should plan")
            .collect()
            .await
            .expect_err("false and NULL conditions must fail");
        assert!(
            error.to_string().contains(expected),
            "expected error containing {expected:?}, got {error}"
        );
    }
}
