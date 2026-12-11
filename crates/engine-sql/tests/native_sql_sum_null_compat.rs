use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

/// Spark 4.3.0: sum over NULL-typed input is a NULL DOUBLE.
#[tokio::test]
async fn sum_of_null_column_is_null_double() {
    let batches = NativeSession::new()
        .sql("SELECT sum(col) FROM VALUES (NULL), (NULL) AS tab(col)")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    assert_eq!(batches[0].column(0).data_type(), &DataType::Float64);
    assert!(batches[0].column(0).is_null(0));
}
