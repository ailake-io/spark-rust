use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_size_matches_spark_length_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_size(array('b', 'd', 'c', 'a')) AS populated, \
                array_size(CAST(array() AS ARRAY<INT>)) AS empty, \
                array_size(array(CAST(NULL AS INT), 2)) AS includes_null, \
                array_size(CAST(NULL AS ARRAY<INT>)) AS null_array",
        )
        .await
        .expect("array_size should plan")
        .collect()
        .await
        .expect("array_size should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("array_size returns INT")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 4);
    assert_eq!(values[1].value(0), 0);
    assert_eq!(values[2].value(0), 2);
    assert!(values[3].is_null(0));
}
