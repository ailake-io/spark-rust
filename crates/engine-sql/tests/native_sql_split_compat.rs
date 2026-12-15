use datafusion::arrow::array::{Array, ListArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn split_values(array: &dyn Array, row: usize) -> Option<Vec<String>> {
    let values = array
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("split should return ARRAY<STRING>");
    if values.is_null(row) {
        return None;
    }
    let item_values = values.value(row);
    let items = item_values
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("split array elements should be STRING");
    Some(
        (0..items.len())
            .map(|index| items.value(index).to_owned())
            .collect(),
    )
}

#[tokio::test]
async fn split_matches_spark_limit_and_zero_width_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                split('a,b,', ',') AS default_limit, \
                split('a,b,', ',', -1) AS negative_one_limit, \
                split('a,b,', ',', 0) AS zero_limit, \
                split('a,b,', ',', 2) AS positive_limit, \
                split('abc', '(?=b)') AS zero_width, \
                split('abc', '') AS empty_pattern",
        )
        .await
        .expect("split query should plan")
        .collect()
        .await
        .expect("split query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::List(_)));
    }
    let expected = [
        Some(vec!["a", "b", ""]),
        Some(vec!["a", "b", ""]),
        Some(vec!["a", "b"]),
        Some(vec!["a", "b,"]),
        Some(vec!["a", "bc"]),
        Some(vec!["a", "b", "c", ""]),
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(
            split_values(column.as_ref(), 0),
            expected.map(|values| values.into_iter().map(str::to_owned).collect())
        );
    }
}

#[tokio::test]
async fn split_propagates_null_and_rejects_invalid_patterns() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                split(CAST(NULL AS STRING), ',') AS null_input, \
                split('a,b', CAST(NULL AS STRING)) AS null_pattern, \
                split('a,b', ',', CAST(NULL AS INT)) AS null_limit",
        )
        .await
        .expect("split NULL query should plan")
        .collect()
        .await
        .expect("split should propagate NULL inputs");
    let batch = &batches[0];
    for column in batch.columns() {
        assert!(column.is_null(0), "NULL split argument should yield NULL");
    }

    let result = NativeSession::new()
        .sql("SELECT split('abc', '[')")
        .await
        .expect("invalid split pattern query should plan")
        .collect()
        .await;
    let error = result.expect_err("invalid regular expression should fail");
    assert!(
        error.to_string().contains("[INVALID_PARAMETER_VALUE.PATTERN]"),
        "unexpected error: {error}"
    );
}
