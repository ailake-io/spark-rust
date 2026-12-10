use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn split_part_matches_spark_indices_empty_delimiter_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                split_part('11.12.13', '.', 1) AS first_part, \
                split_part('11.12.13', '.', 3) AS last_part, \
                split_part('11.12.13', '.', -2) AS negative_part, \
                split_part('11.12.13', '.', 4) AS positive_out_of_range, \
                split_part('11.12.13', '.', -4) AS negative_out_of_range, \
                split_part('left|right', '/', 1) AS missing_delimiter, \
                split_part('left|right', '', 1) AS empty_delimiter_first, \
                split_part('left|right', '', -1) AS empty_delimiter_last, \
                split_part('left|right', '', 2) AS empty_delimiter_out_of_range, \
                split_part('猫🍰東京🍰犬', '🍰', -2) AS unicode_negative, \
                split_part(CAST(NULL AS STRING), '.', 1) AS null_source, \
                split_part('a.b', CAST(NULL AS STRING), 1) AS null_delimiter, \
                split_part('a.b', '.', CAST(NULL AS INT)) AS null_index",
        )
        .await
        .expect("split_part query should plan")
        .collect()
        .await
        .expect("split_part query should execute");

    let batch = &batches[0];
    let expected = [
        Some("11"),
        Some("13"),
        Some("12"),
        Some(""),
        Some(""),
        Some("left|right"),
        Some("left|right"),
        Some("left|right"),
        Some(""),
        Some("東京"),
        None,
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert!(matches!(
            column.data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        let actual = if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
            (!values.is_null(0)).then(|| values.value(0))
        } else {
            let values = column
                .as_any()
                .downcast_ref::<StringViewArray>()
                .expect("split_part should return STRING");
            (!values.is_null(0)).then(|| values.value(0))
        };
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn split_part_rejects_zero_index_like_spark() {
    let frame = NativeSession::new()
        .sql("SELECT split_part('a.b', '.', 0)")
        .await
        .expect("split_part query should plan before evaluating index zero");
    assert!(
        frame.collect().await.is_err(),
        "Spark split_part index zero is invalid"
    );
}
