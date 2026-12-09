use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn length_matches_spark_string_and_binary_counts() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                length('Spark  ') AS trailing_spaces, \
                length('Aé🙂 ') AS unicode_characters, \
                length('') AS empty_string, \
                length(CAST(NULL AS STRING)) AS null_string, \
                length(unhex('410042')) AS binary_with_zero, \
                length(unhex('41004200')) AS binary_trailing_zero, \
                length(unhex('')) AS empty_binary, \
                length(CAST(NULL AS BINARY)) AS null_binary",
        )
        .await
        .expect("length should plan")
        .collect()
        .await
        .expect("length should execute");

    let lengths = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Spark length returns INT")
        })
        .collect::<Vec<_>>();

    assert_eq!(lengths[0].value(0), 7);
    assert_eq!(lengths[1].value(0), 4);
    assert_eq!(lengths[2].value(0), 0);
    assert!(lengths[3].is_null(0));
    assert_eq!(lengths[4].value(0), 3);
    assert_eq!(lengths[5].value(0), 4);
    assert_eq!(lengths[6].value(0), 0);
    assert!(lengths[7].is_null(0));
}
