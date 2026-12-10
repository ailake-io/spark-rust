use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn url_codec_matches_utf8_form_encoding_and_decoding() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT \
                url_encode('a b+c/é~!*''()') AS encoded, \
                url_decode('a+b%2Bc%2F%C3%A9%7E%21*%27%28%29') AS decoded, \
                try_url_decode('%C3%28') AS malformed_utf8",
        )
        .await
        .expect("URL codec expressions should plan")
        .collect()
        .await
        .expect("URL codec expressions should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
    assert_eq!(batch.column(1).data_type(), &DataType::Utf8);
    assert_eq!(batch.column(2).data_type(), &DataType::Utf8);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("URL codec should return STRING")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), "a+b%2Bc%2F%C3%A9%7E%21*%27%28%29");
    assert_eq!(values[1].value(0), "a b+c/é~!*'()");
    // URLDecoder decodes escaped bytes as UTF-8 and substitutes U+FFFD for
    // malformed byte sequences; only malformed `%HH` syntax is an error.
    assert_eq!(values[2].value(0), "�(");
}

#[tokio::test]
async fn try_url_decode_nulls_malformed_escapes_but_url_decode_errors() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT \
                try_url_decode('%') AS trailing_percent, \
                try_url_decode('%A') AS short_escape, \
                try_url_decode('%XZ') AS bad_hex, \
                try_url_decode(CAST(NULL AS STRING)) AS null_try_input, \
                url_encode(CAST(NULL AS STRING)) AS null_encode_input, \
                url_decode(CAST(NULL AS STRING)) AS null_decode_input",
        )
        .await
        .expect("try_url_decode should plan")
        .collect()
        .await
        .expect("try_url_decode should return NULL for malformed escapes");

    let batch = &batches[0];
    for column in batch.columns() {
        assert!(matches!(
            column.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ));
        assert!(column.is_null(0));
    }

    for input in ["%", "%A", "%XZ"] {
        let query = format!("SELECT url_decode('{input}')");
        let error = match session.sql(&query).await {
            Ok(plan) => plan
                .collect()
                .await
                .expect_err("url_decode should reject malformed percent escapes"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("url_decode"),
            "unexpected url_decode error for {input}: {error}"
        );
    }
}
