use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn repeat_matches_spark_string_and_count_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT repeat(text, count) AS repeated \
             FROM VALUES \
                ('é', CAST(2 AS INT)), \
                ('', CAST(3 AS INT)), \
                ('x', CAST(0 AS INT)), \
                ('x', CAST(-2 AS INT)), \
                (CAST(NULL AS STRING), CAST(2 AS INT)), \
                ('x', CAST(NULL AS INT)) \
             AS input(text, count)",
        )
        .await
        .expect("repeat query should plan")
        .collect()
        .await
        .expect("repeat query should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
    let output = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("repeat returns STRING");
    assert_eq!(batch.num_rows(), 6);
    assert_eq!(output.value(0), "éé");
    assert_eq!(output.value(1), "");
    assert_eq!(output.value(2), "");
    assert_eq!(output.value(3), "");
    assert!(output.is_null(4));
    assert!(output.is_null(5));
}
