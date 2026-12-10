use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn count_matches_spark_row_null_and_multi_expression_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT count(*) AS all_rows, count(a) AS non_null_a, \
                    count(a, b) AS non_null_pair, count(a, b, c) AS non_null_triple \
             FROM VALUES \
                (1, 1, 1), \
                (1, CAST(NULL AS INT), 1), \
                (CAST(NULL AS INT), 1, 1), \
                (3, 3, CAST(NULL AS INT)), \
                (CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT)) \
             AS t(a, b, c)",
        )
        .await
        .expect("Spark count forms should plan")
        .collect()
        .await
        .expect("Spark count forms should execute");

    let batch = &batches[0];
    assert!(
        batch
            .columns()
            .iter()
            .all(|column| column.data_type() == &DataType::Int64)
    );
    let counts = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Spark count returns BIGINT")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(counts, [5, 3, 2, 1]);
}

#[tokio::test]
async fn count_returns_zero_for_empty_global_aggregation() {
    let batches = NativeSession::new()
        .sql("SELECT count(*) AS all_rows, count(value) AS non_null FROM VALUES (1) AS t(value) WHERE false")
        .await
        .expect("empty count should plan")
        .collect()
        .await
        .expect("empty count should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        let counts = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Spark count returns BIGINT");
        assert_eq!(counts.value(0), 0);
    }
}
