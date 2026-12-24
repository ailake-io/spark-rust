use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    let values = array
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("regexp_substr should return STRING");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn regexp_substr_matches_spark_first_match_capture_null_and_unicode_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                regexp_substr('Steven Jones and Stephen Smith', 'Ste(v|ph)en') AS capture_match, \
                regexp_substr('x😀A中y', '(😀)(A中)') AS unicode_match, \
                regexp_substr('abc', '[0-9]+') AS no_match, \
                regexp_substr('', 'a') AS empty_input, \
                regexp_substr('', '') AS empty_match, \
                regexp_substr(CAST(NULL AS STRING), 'a') AS null_input, \
                regexp_substr('abc', CAST(NULL AS STRING)) AS null_pattern",
        )
        .await
        .expect("regexp_substr query should plan")
        .collect()
        .await
        .expect("regexp_substr query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 7);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Utf8);
    }
    let expected = [
        Some("Steven"),
        Some("😀A中"),
        None,
        None,
        // Spark's regexp_substr is nullif(regexp_extract(..), ''): NULL.
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(string_value(column.as_ref(), 0), expected);
    }
}

#[tokio::test]
async fn regexp_substr_rejects_invalid_pattern() {
    let result = NativeSession::new()
        .sql("SELECT regexp_substr('abc', '[')")
        .await
        .expect("invalid regexp_substr query should plan")
        .collect()
        .await;
    let error = result.expect_err("invalid regular expression should fail");
    assert!(
        error
            .to_string()
            .contains("[INVALID_PARAMETER_VALUE.PATTERN]"),
        "unexpected error: {error}"
    );
}
