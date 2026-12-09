use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use engine_sql::NativeSession;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!("replace should return STRING, got {:?}", array.data_type());
    }
}

#[tokio::test]
async fn replace_matches_spark_optional_and_empty_replacement_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                replace('ABCabc', 'abc', 'DEF') AS explicit_replacement, \
                replace('ABCabc', 'abc') AS omitted_replacement, \
                replace('ABCabc', 'abc', '') AS empty_replacement, \
                replace('aééz', 'é', '猫') AS unicode_matches, \
                replace('abc', '', 'x') AS empty_search, \
                replace('ABCabc', 'missing') AS absent_search, \
                replace(CAST(NULL AS STRING), 'a', 'b') AS null_input, \
                replace('abc', CAST(NULL AS STRING), 'x') AS null_search, \
                replace('abc', 'b', CAST(NULL AS STRING)) AS null_replacement",
        )
        .await
        .expect("replace SQL should plan")
        .collect()
        .await
        .expect("replace SQL should execute");

    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0).as_ref(), 0), Some("ABCDEF"));
    assert_eq!(string_value(batch.column(1).as_ref(), 0), Some("ABC"));
    assert_eq!(string_value(batch.column(2).as_ref(), 0), Some("ABC"));
    assert_eq!(string_value(batch.column(3).as_ref(), 0), Some("a猫猫z"));
    assert_eq!(string_value(batch.column(4).as_ref(), 0), Some("abc"));
    assert_eq!(string_value(batch.column(5).as_ref(), 0), Some("ABCabc"));
    assert!(batch.column(6).is_null(0));
    assert!(batch.column(7).is_null(0));
    assert!(batch.column(8).is_null(0));
}
