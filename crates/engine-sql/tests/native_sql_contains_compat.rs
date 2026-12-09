use datafusion::arrow::array::{Array, BooleanArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn contains_matches_spark_string_binary_case_and_null_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                contains('Spark SQL', 'SQL') AS suffix, \
                contains('Spark SQL', 'spark') AS case_sensitive, \
                contains('héllø', 'llø') AS unicode, \
                contains('abc', '') AS empty_needle, \
                contains(CAST('abc' AS BINARY), CAST('b' AS BINARY)) AS binary_match, \
                contains('abc', CAST(NULL AS STRING)) AS null_right, \
                contains(CAST(NULL AS STRING), 'a') AS null_left",
        )
        .await
        .expect("contains should plan")
        .collect()
        .await
        .expect("contains should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("contains should return BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(values[0].value(0));
    assert!(!values[1].value(0));
    assert!(values[2].value(0));
    assert!(values[3].value(0));
    assert!(values[4].value(0));
    assert!(values[5].is_null(0));
    assert!(values[6].is_null(0));
}
