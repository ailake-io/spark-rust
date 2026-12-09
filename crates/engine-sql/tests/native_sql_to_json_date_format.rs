use datafusion::arrow::array::Array;
use datafusion::arrow::array::StringArray;
use engine_sql::NativeSession;

#[tokio::test]
async fn to_json_date_format_uses_spark_numeric_pattern_fields() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'dd/MM/yyyy')) AS json")
        .await
        .expect("to_json dateFormat query should plan")
        .collect()
        .await
        .expect("to_json dateFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"date":"05/03/2024"}"#);
}

#[tokio::test]
async fn to_json_date_format_preserves_quoted_literals() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'yyyy ''month'' MM')) AS json")
        .await
        .expect("quoted dateFormat query should plan")
        .collect()
        .await
        .expect("quoted dateFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"date":"2024 month 03"}"#);
}

#[tokio::test]
async fn to_json_date_format_supports_textual_months_and_weekdays() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'EEEE, MMMM d, yyyy')) AS json")
        .await
        .expect("textual dateFormat query should plan")
        .collect()
        .await
        .expect("textual dateFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"date":"Tuesday, March 5, 2024"}"#);
}

#[tokio::test]
async fn to_json_timestamp_format_supports_numeric_datetime_fields() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('ts', TIMESTAMP '2024-03-05 16:07:08.123'), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSS')) AS json")
        .await
        .expect("timestampFormat query should plan")
        .collect()
        .await
        .expect("timestampFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"ts":"2024-03-05 16:07:08.123"}"#);
}

#[tokio::test]
async fn to_json_date_format_handles_zero_row_batches() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'dd/MM/yyyy')) AS json WHERE false")
        .await
        .expect("zero-row to_json query should plan")
        .collect()
        .await
        .expect("zero-row to_json query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
}
