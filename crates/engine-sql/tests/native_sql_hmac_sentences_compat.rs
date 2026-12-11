use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Expected values come from Spark 4.3.0's own examples.
#[tokio::test]
async fn hmac_and_sentences_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT hex(hmac('key', 'message')), hex(hmac('key', 'message', 'SHA-512')), \
             CAST(sentences('Hi there! Good morning.') AS STRING), \
             CAST(sentences('Hi there! Good morning.', 'en', 'US') AS STRING), \
             hmac(NULL, 'x')",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    let expected = [
        "6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A",
        "E477384D7CA229DD1426E64B63EBF2D36EBD6D7E669A6735424E72EA6C01D3F8\
         B56EB39C36D8232F5427999B8D1A3F9CD1128FC69F4D75B434216810FA367E98",
        "[[Hi, there], [Good, morning]]",
        "[[Hi, there], [Good, morning]]",
    ];
    for (index, expected) in expected.iter().enumerate() {
        let value = array_value_to_string(batches[0].column(index), 0).unwrap();
        assert_eq!(value, *expected, "column {index}");
    }
    assert!(batches[0].column(4).is_null(0));
}
