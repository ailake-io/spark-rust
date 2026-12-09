use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn endswith_matches_literal_spark_string_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                endswith('apache spark', 'spark') AS suffix, \
                endswith('café', 'fé') AS unicode_suffix, \
                endswith('spark', '') AS empty_suffix, \
                endswith(CAST('Spark SQL' AS BINARY), CAST('SQL' AS BINARY)) AS binary_suffix, \
                endswith('Spark', 'spark') AS case_sensitive, \
                endswith(CAST(NULL AS STRING), 'x') AS null_input, \
                endswith('x', CAST(NULL AS STRING)) AS null_suffix",
        )
        .await
        .expect("endswith should plan")
        .collect()
        .await
        .expect("endswith should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("endswith returns BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(values[0].value(0));
    assert!(values[1].value(0));
    assert!(values[2].value(0));
    assert!(values[3].value(0));
    assert!(!values[4].value(0));
    assert!(values[5].is_null(0));
    assert!(values[6].is_null(0));
}
