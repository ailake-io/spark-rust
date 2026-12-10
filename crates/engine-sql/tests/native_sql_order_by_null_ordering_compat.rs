use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

async fn ordered_values(session: &NativeSession, ordering: &str) -> Vec<Option<i32>> {
    let batches = session
        .sql(&format!(
            "SELECT value FROM (\
                SELECT CAST(NULL AS INT) AS value \
                UNION ALL SELECT CAST(2 AS INT) \
                UNION ALL SELECT CAST(1 AS INT)\
             ) AS input ORDER BY value {ordering}"
        ))
        .await
        .expect("ORDER BY query should plan")
        .collect()
        .await
        .expect("ORDER BY query should execute");

    batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("value should remain INT");
            (0..batch.num_rows())
                .map(|row| (!values.is_null(row)).then(|| values.value(row)))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn order_by_uses_spark_default_null_order_and_honors_explicit_overrides() {
    let session = NativeSession::new();

    assert_eq!(
        ordered_values(&session, "ASC").await,
        [None, Some(1), Some(2)]
    );
    assert_eq!(
        ordered_values(&session, "DESC").await,
        [Some(2), Some(1), None]
    );
    assert_eq!(
        ordered_values(&session, "ASC NULLS LAST").await,
        [Some(1), Some(2), None]
    );
    assert_eq!(
        ordered_values(&session, "DESC NULLS FIRST").await,
        [None, Some(2), Some(1)]
    );
}
