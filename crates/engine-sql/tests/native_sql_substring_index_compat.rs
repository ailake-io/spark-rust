use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn substring_index_matches_spark_direction_count_unicode_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                substring_index('www.apache.org', '.', 2) AS spark_example, \
                substring_index('猫🍰東京🍰犬', '🍰', 2) AS unicode_positive, \
                substring_index('猫🍰東京🍰犬', '🍰', -1) AS unicode_negative_one, \
                substring_index('猫🍰東京🍰犬', '🍰', -2) AS unicode_negative_two, \
                substring_index('a/b/c', '/', 0) AS zero_count, \
                substring_index('a/b/c', '/', 9) AS count_beyond_delimiters, \
                substring_index('A.B.C', 'b', 1) AS case_sensitive_delimiter, \
                substring_index(CAST(NULL AS STRING), '/', 1) AS null_input, \
                substring_index('a/b', CAST(NULL AS STRING), 1) AS null_delimiter, \
                substring_index('a/b', '/', CAST(NULL AS INT)) AS null_count",
        )
        .await
        .expect("substring_index query should plan")
        .collect()
        .await
        .expect("substring_index query should execute");

    let batch = &batches[0];
    let expected = [
        Some("www.apache"),
        Some("猫🍰東京"),
        Some("犬"),
        Some("東京🍰犬"),
        Some(""),
        Some("a/b/c"),
        Some("A.B.C"),
        None,
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Utf8);
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("substring_index should return STRING");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
