use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn regexp_count_matches_spark_count_null_unicode_and_zero_width_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                regexp_count('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en') AS spark_example, \
                regexp_count('abcdefghijklmnopqrstuvwxyz', '[a-z]{3}') AS non_overlapping, \
                regexp_count('abc', '[0-9]+') AS no_match, \
                regexp_count('😀a😀', '😀') AS unicode_match, \
                regexp_count('aaa', '(?=a)') AS zero_width, \
                regexp_count('banana', '(?=(ana))') AS overlapping_lookahead, \
                regexp_count('abc', '') AS empty_pattern, \
                regexp_count(CAST(NULL AS STRING), 'a') AS null_input, \
                regexp_count('abc', CAST(NULL AS STRING)) AS null_pattern",
        )
        .await
        .expect("regexp_count query should plan")
        .collect()
        .await
        .expect("regexp_count query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 9);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            let values = column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("regexp_count should return BIGINT");
            (!values.is_null(0)).then(|| values.value(0))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            Some(2),
            Some(8),
            Some(0),
            Some(2),
            Some(3),
            Some(2),
            Some(4),
            None,
            None,
        ]
    );
}

#[tokio::test]
async fn regexp_count_rejects_invalid_pattern() {
    let result = NativeSession::new()
        .sql("SELECT regexp_count('abc', '[')")
        .await
        .expect("invalid regexp_count query should plan")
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
