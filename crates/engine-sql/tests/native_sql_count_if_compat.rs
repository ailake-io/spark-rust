use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn count_if_counts_only_true_and_returns_non_nullable_bigint() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT count_if(predicate) AS matches FROM VALUES (TRUE), (FALSE), (CAST(NULL AS BOOLEAN)), (TRUE) AS t(predicate)")
        .await
        .expect("count_if query should plan")
        .collect()
        .await
        .expect("count_if query should execute");

    let batch = &batches[0];
    let schema = batch.schema();
    let field = schema.field(0);
    assert_eq!(field.data_type(), &DataType::Int64);
    assert!(!field.is_nullable());
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count_if should return BIGINT");
    assert_eq!(result.values(), &[2]);
}

#[tokio::test]
async fn count_if_respects_filter_and_grouping() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT grp, count_if(predicate) FILTER (WHERE include_row) AS matches FROM VALUES ('a', TRUE, TRUE), ('a', TRUE, FALSE), ('a', CAST(NULL AS BOOLEAN), TRUE), ('a', FALSE, TRUE), ('b', FALSE, TRUE), ('b', TRUE, TRUE) AS t(grp, predicate, include_row) GROUP BY grp ORDER BY grp")
        .await
        .expect("grouped count_if query should plan")
        .collect()
        .await
        .expect("grouped count_if query should execute");

    let batch = &batches[0];
    let groups = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("group output");
    let counts = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count_if output");
    assert_eq!(
        groups.iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("b")]
    );
    assert_eq!(counts.values(), &[1, 1]);
}

#[tokio::test]
async fn count_if_returns_zero_for_empty_global_aggregate() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT count_if(predicate) AS matches FROM (SELECT CAST(TRUE AS BOOLEAN) AS predicate WHERE FALSE) empty_input")
        .await
        .expect("empty count_if query should plan")
        .collect()
        .await
        .expect("empty count_if query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count_if should return BIGINT");
    assert_eq!(result.values(), &[0]);
}

#[tokio::test]
async fn count_if_sliding_window_retracts_rows_correctly() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT count_if(predicate) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS matches FROM VALUES (1, TRUE), (2, FALSE), (3, TRUE), (4, CAST(NULL AS BOOLEAN)), (5, FALSE) AS t(id, predicate) ORDER BY id")
        .await
        .expect("window count_if query should plan")
        .collect()
        .await
        .expect("window count_if query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("window count_if should return BIGINT");
    assert_eq!(result.values(), &[1, 1, 1, 1, 0]);
}
