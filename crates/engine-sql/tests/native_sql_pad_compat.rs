use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn lpad_and_rpad_match_spark_unicode_and_truncation_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                lpad('é', 3, '中') AS left_padded, \
                rpad('é', 3, 'xy') AS right_padded, \
                lpad('abcd', 2, 'x') AS left_truncated, \
                rpad('abcd', 2, 'x') AS right_truncated, \
                lpad('a', 0) AS empty_result, \
                rpad('a', 4, '') AS empty_pad, \
                lpad(CAST(NULL AS STRING), 3) AS null_input",
        )
        .await
        .expect("padding query should plan")
        .collect()
        .await
        .expect("padding query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Utf8);
    }
    let strings = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(strings[0].value(0), "中中é");
    assert_eq!(strings[1].value(0), "éxy");
    assert_eq!(strings[2].value(0), "ab");
    assert_eq!(strings[3].value(0), "ab");
    assert_eq!(strings[4].value(0), "");
    assert_eq!(strings[5].value(0), "a");
    assert!(strings[6].is_null(0));
}
