use datafusion::arrow::array::{Array, BinaryArray, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn encode_uses_spark_4_strict_charset_semantics() {
    let session = NativeSession::new();

    let error = session
        .sql("SELECT encode('é', 'US-ASCII')")
        .await
        .expect("encode query should plan")
        .collect()
        .await
        .expect_err("unmappable characters must fail by default");
    assert!(error.to_string().contains("MALFORMED_CHARACTER_CODING"));

    let error = session
        .sql("SELECT encode('Spark', 'UTF8')")
        .await
        .expect("encode query should plan")
        .collect()
        .await
        .expect_err("non-canonical aliases must fail by default");
    assert!(
        error
            .to_string()
            .contains("INVALID_PARAMETER_VALUE.CHARSET")
    );

    let batches = session
        .sql("SELECT encode('', 'UTF-16') AS empty, encode('A', 'UTF-16') AS non_empty")
        .await
        .expect("canonical charsets should plan")
        .collect()
        .await
        .expect("canonical charsets should encode");
    let batch = &batches[0];
    let empty = batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("binary output");
    let non_empty = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("binary output");
    assert_eq!(empty.value(0), b"");
    assert_eq!(non_empty.value(0), &[0xFE, 0xFF, 0x00, b'A']);

    let error = session
        .sql("SELECT decode(unhex('FF'), 'UTF-8')")
        .await
        .expect("decode query should plan")
        .collect()
        .await
        .expect_err("malformed UTF-8 must fail by default");
    assert!(error.to_string().contains("MALFORMED_CHARACTER_CODING"));

    let error = session
        .sql("SELECT decode(unhex('41'), 'UTF8')")
        .await
        .expect("decode query should plan")
        .collect()
        .await
        .expect_err("non-canonical aliases must fail by default");
    assert!(
        error
            .to_string()
            .contains("INVALID_PARAMETER_VALUE.CHARSET")
    );

    session
        .set_spark_config("spark.sql.legacy.codingErrorAction", "true")
        .expect("legacy coding mode should be configurable");
    let batches = session
        .sql("SELECT decode(unhex('FF'), 'UTF-8') AS decoded")
        .await
        .expect("legacy decode query should plan")
        .collect()
        .await
        .expect("legacy coding mode should replace malformed bytes");
    let decoded = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string output");
    assert_eq!(decoded.value(0), "�");

    session
        .set_spark_config("spark.sql.legacy.javaCharsets", "true")
        .expect("legacy charset aliases should be configurable");
    let batches = session
        .sql("SELECT decode(unhex('41'), 'UTF8') AS decoded")
        .await
        .expect("legacy charset query should plan")
        .collect()
        .await
        .expect("legacy charset aliases should decode");
    let decoded = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string output");
    assert_eq!(decoded.value(0), "A");
}
