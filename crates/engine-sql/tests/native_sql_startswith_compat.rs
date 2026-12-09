use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn startswith_matches_spark_string_binary_case_and_null_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                startswith('apache spark', 'apache') AS prefix, \
                startswith('café', 'ca') AS unicode, \
                startswith('spark', '') AS empty_prefix, \
                startswith(CAST('Spark SQL' AS BINARY), CAST('Spark' AS BINARY)) AS binary_prefix, \
                startswith('Spark', 'spark') AS case_sensitive, \
                startswith(CAST(NULL AS STRING), 'x') AS null_input, \
                startswith('x', CAST(NULL AS STRING)) AS null_prefix",
        )
        .await
        .expect("startswith should plan")
        .collect()
        .await
        .expect("startswith should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("startswith should return BOOLEAN")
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
