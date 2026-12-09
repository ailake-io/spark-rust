use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn sha_alias_matches_sha1_for_string_binary_utf8_and_null() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT sha('Spark') AS string_spark, \
                    sha(CAST('Spark' AS BINARY)) AS binary_spark, \
                    sha('café') AS utf8_text, \
                    sha(CAST(NULL AS BINARY)) AS null_binary, \
                    sha1('Spark') AS sha1_string",
        )
        .await
        .expect("sha aliases should plan")
        .collect()
        .await
        .expect("sha aliases should execute");

    let batch = &batches[0];
    for index in 0..5 {
        assert_eq!(
            batch.column(index).data_type(),
            &datafusion::arrow::datatypes::DataType::Utf8
        );
    }
    let output = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("SHA output is a hex string")
        })
        .collect::<Vec<_>>();

    assert_eq!(
        output[0].value(0),
        "85f5955f4b27a9a4c2aab6ffe5d7189fc298b92c"
    );
    assert_eq!(output[1].value(0), output[0].value(0));
    assert_eq!(
        output[2].value(0),
        "f424452a9673918c6f09b0cdd35b20be8e6ae7d7"
    );
    assert!(output[3].is_null(0));
    assert_eq!(output[4].value(0), output[0].value(0));
}
