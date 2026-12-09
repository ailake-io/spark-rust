use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use engine_sql::NativeSession;

fn string_value(array: &ArrayRef, row: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else {
        panic!(
            "left/right should return STRING, got {:?}",
            array.data_type()
        );
    }
}

#[tokio::test]
async fn left_right_match_spark_length_unicode_boundary_and_null_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                left('你好abc', 2) AS left_unicode, \
                right('你好abc', 2) AS right_unicode, \
                left('Spark', 0) AS left_zero, \
                right('Spark', 0) AS right_zero, \
                left('Spark', -1) AS left_negative, \
                right('Spark', -1) AS right_negative, \
                left('cat', 99) AS left_long, \
                right('cat', 99) AS right_long, \
                left('', 2) AS left_empty, \
                right('', 2) AS right_empty, \
                left(CAST(NULL AS STRING), 2) AS null_input, \
                right('Spark', CAST(NULL AS INT)) AS null_length, \
                left('Spark', '2') AS left_string_length, \
                right('Spark', '2') AS right_string_length",
        )
        .await
        .expect("left/right should plan")
        .collect()
        .await
        .expect("left/right should execute");

    let values = &batches[0].columns();
    assert_eq!(string_value(&values[0], 0).as_deref(), Some("你好"));
    assert_eq!(string_value(&values[1], 0).as_deref(), Some("bc"));
    assert_eq!(string_value(&values[2], 0).as_deref(), Some(""));
    assert_eq!(string_value(&values[3], 0).as_deref(), Some(""));
    assert_eq!(string_value(&values[4], 0).as_deref(), Some(""));
    assert_eq!(string_value(&values[5], 0).as_deref(), Some(""));
    assert_eq!(string_value(&values[6], 0).as_deref(), Some("cat"));
    assert_eq!(string_value(&values[7], 0).as_deref(), Some("cat"));
    assert_eq!(string_value(&values[8], 0).as_deref(), Some(""));
    assert_eq!(string_value(&values[9], 0).as_deref(), Some(""));
    assert_eq!(string_value(&values[10], 0), None);
    assert_eq!(string_value(&values[11], 0), None);
    assert_eq!(string_value(&values[12], 0).as_deref(), Some("Sp"));
    assert_eq!(string_value(&values[13], 0).as_deref(), Some("rk"));
}
