use datafusion::arrow::array::Array;
use datafusion::arrow::array::Int64Array;
use engine_sql::NativeSession;

#[tokio::test]
async fn count_distinct_multiple_expressions_skips_null_tuples_and_keeps_filter() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "WITH input(a, b, c, keep) AS (VALUES \
                 (1, 'x', 'z', TRUE), (1, 'x', 'z', TRUE), \
                 (2, 'y', 'z', TRUE), (2, 'y', 'z', FALSE), \
                 (1, CAST(NULL AS VARCHAR), 'z', TRUE), \
                 (CAST(NULL AS INT), 'x', 'z', TRUE)) \
             SELECT count(DISTINCT a, b) AS pairs, \
                    count(DISTINCT a, b, c) AS triples, \
                    count(DISTINCT a, b) FILTER (WHERE keep) AS filtered_pairs \
             FROM input",
        )
        .await
        .expect("multi-expression COUNT DISTINCT should plan")
        .collect()
        .await
        .expect("multi-expression COUNT DISTINCT should execute");

    let batch = &batches[0];
    for (index, expected) in [2, 2, 2].into_iter().enumerate() {
        let actual = batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("COUNT result type should be BIGINT");
        assert!(!actual.is_null(0));
        assert_eq!(actual.value(0), expected);
    }
}
