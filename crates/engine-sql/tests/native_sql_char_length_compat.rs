use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn char_length_matches_spark_unicode_binary_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                char_length('Aé🙂 ') AS unicode_with_trailing_space, \
                char_length('') AS empty_string, \
                char_length(CAST(NULL AS STRING)) AS null_string, \
                char_length(unhex('410042')) AS binary_with_zero, \
                char_length(CAST(NULL AS BINARY)) AS null_binary",
        )
        .await
        .expect("char_length should plan as the native Spark length alias")
        .collect()
        .await
        .expect("char_length should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 5);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let lengths = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Spark char_length returns INT")
        })
        .collect::<Vec<_>>();

    assert_eq!(lengths[0].value(0), 4);
    assert_eq!(lengths[1].value(0), 0);
    assert!(lengths[2].is_null(0));
    assert_eq!(lengths[3].value(0), 3);
    assert!(lengths[4].is_null(0));
}
