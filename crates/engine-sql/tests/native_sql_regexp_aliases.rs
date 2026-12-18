use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn boolean_value(array: &dyn Array, row: usize) -> Option<bool> {
    let values = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("regexp aliases should return BOOLEAN");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn regexp_and_rlike_match_spark_regexp_like_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                regexp('abc', 'a.c') AS regexp_match, \
                regexp_like('abc', 'a.c') AS regexp_like_match, \
                regexp('abc', 'z') AS regexp_no_match, \
                rlike('x😀中y', '😀中') AS rlike_unicode_match, \
                regexp(CAST(NULL AS STRING), 'a') AS regexp_null_input, \
                rlike('abc', CAST(NULL AS STRING)) AS rlike_null_pattern",
        )
        .await
        .expect("regexp alias query should plan")
        .collect()
        .await
        .expect("regexp alias query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Boolean);
    }
    let expected = [Some(true), Some(true), Some(false), Some(true), None, None];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(boolean_value(column.as_ref(), 0), expected);
    }
}

#[tokio::test]
async fn regexp_and_rlike_reject_invalid_patterns() {
    for sql in ["SELECT regexp('abc', '[')", "SELECT rlike('abc', '[')"] {
        let result = NativeSession::new()
            .sql(sql)
            .await
            .expect("invalid regexp alias query should plan")
            .collect()
            .await;
        let error = result.expect_err("invalid regular expression should fail");
        assert!(
            error
                .to_string()
                .contains("[INVALID_PARAMETER_VALUE.PATTERN]"),
            "{sql}: {error}"
        );
    }
}
