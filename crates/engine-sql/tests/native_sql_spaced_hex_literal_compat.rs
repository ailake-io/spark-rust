use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark's `X '...'` type constructor allows whitespace and pads odd digit
/// counts. Expected values come from Spark 4.3.0 `spark-sql`.
#[tokio::test]
async fn spaced_hex_literals_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT hex(X 'F0') AS a, hex(x 'f0a1') AS b, typeof(X '1010') AS c, \
                hex(X '0') AS d, hex(X'') AS e, length(X 'ABC') AS f",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    let expected = ["F0", "F0A1", "binary", "00", "", "2"];
    for (index, expected) in expected.iter().enumerate() {
        let value = array_value_to_string(batches[0].column(index), 0).unwrap();
        assert_eq!(value, *expected, "column {index}");
    }
}

#[tokio::test]
async fn invalid_spaced_hex_literal_is_rejected_like_spark() {
    let Err(error) = NativeSession::new().sql("SELECT hex(X 'G1')").await else {
        panic!("non-hex digits are invalid");
    };
    assert!(
        error.to_string().contains("INVALID_TYPED_LITERAL"),
        "{error}"
    );
}
