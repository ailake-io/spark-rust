use datafusion::arrow::array::{Array, ListArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field};
use engine_sql::NativeSession;
use std::sync::Arc;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    let values = array
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("regexp_extract should return STRING");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn regexp_extract_matches_spark_group_default_null_and_unicode_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                regexp_extract('100-200', '([0-9]+)-([0-9]+)') AS default_group, \
                regexp_extract('100-200', '([0-9]+)-([0-9]+)', 2) AS explicit_group, \
                regexp_extract('100-200', '([0-9]+)-([0-9]+)', 0) AS whole_match, \
                regexp_extract('ac', '(a)(b)?c', 2) AS unmatched_optional_group, \
                regexp_extract('abc', '([0-9]+)', 1) AS no_match, \
                regexp_extract('😀A中', '(😀)(A)(中)', 1) AS supplementary_group, \
                regexp_extract('😀A中', '(😀)(A)(中)', 3) AS cjk_group, \
                regexp_extract(CAST(NULL AS STRING), '(a)', 1) AS null_input, \
                regexp_extract('abc', CAST(NULL AS STRING), 1) AS null_pattern, \
                regexp_extract('abc', '(a)', CAST(NULL AS INT)) AS null_group_index",
        )
        .await
        .expect("regexp_extract query should plan")
        .collect()
        .await
        .expect("regexp_extract query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 10);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Utf8);
    }
    let expected = [
        Some("100"),
        Some("200"),
        Some("100-200"),
        Some(""),
        Some(""),
        Some("😀"),
        Some("中"),
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(string_value(column.as_ref(), 0), expected);
    }
}

#[tokio::test]
async fn regexp_extract_all_returns_all_groups_and_empty_array_for_no_match() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                regexp_extract_all('a1 b2', '([a-z])([0-9])') AS default_group, \
                regexp_extract_all('a1 b2', '([a-z])([0-9])', 2) AS explicit_group, \
                regexp_extract_all('ac abc', 'a(b)?c', 1) AS optional_group, \
                regexp_extract_all('abc', '([0-9]+)', 1) AS no_match, \
                regexp_extract_all(CAST(NULL AS STRING), '(a)', 1) AS null_input, \
                regexp_extract_all('abc', '(a)', CAST(NULL AS INT)) AS null_index",
        )
        .await
        .expect("regexp_extract_all query should plan")
        .collect()
        .await
        .expect("regexp_extract_all query should execute");

    let batch = &batches[0];
    let expected_type = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    for column in batch.columns() {
        assert_eq!(column.data_type(), &expected_type);
    }

    let read_strings = |column: usize| -> Option<Vec<String>> {
        let values = batch
            .column(column)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("regexp_extract_all should return ARRAY<STRING>");
        if values.is_null(0) {
            return None;
        }
        let values = values.value(0);
        let elements = values
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("regexp_extract_all elements should be STRING");
        Some(
            (0..elements.len())
                .map(|i| elements.value(i).to_owned())
                .collect(),
        )
    };

    assert_eq!(read_strings(0), Some(vec!["a".to_owned(), "b".to_owned()]));
    assert_eq!(read_strings(1), Some(vec!["1".to_owned(), "2".to_owned()]));
    assert_eq!(read_strings(2), Some(vec!["".to_owned(), "b".to_owned()]));
    assert_eq!(read_strings(3), Some(vec![]));
    assert_eq!(read_strings(4), None);
    assert_eq!(read_strings(5), None);
}

async fn query_error(sql: &str) -> String {
    match NativeSession::new().sql(sql).await {
        Err(error) => error.to_string(),
        Ok(dataframe) => dataframe
            .collect()
            .await
            .expect_err("invalid regexp_extract input should fail")
            .to_string(),
    }
}

#[tokio::test]
async fn regexp_extract_rejects_invalid_group_indices_and_patterns() {
    for sql in [
        "SELECT regexp_extract('abc', '(a)', -1)",
        "SELECT regexp_extract('abc', '(a)', 2)",
        "SELECT regexp_extract_all('abc', '(a)', -1)",
        "SELECT regexp_extract_all('abc', '(a)', 2)",
    ] {
        let error = query_error(sql).await;
        assert!(error.contains("group index"), "{sql}: {error}");
    }

    for sql in [
        "SELECT regexp_extract('abc', '(', 1)",
        "SELECT regexp_extract_all('abc', '(', 1)",
    ] {
        let error = query_error(sql).await;
        assert!(
            error.contains("[INVALID_PARAMETER_VALUE.PATTERN]"),
            "{sql}: {error}"
        );
    }
}
