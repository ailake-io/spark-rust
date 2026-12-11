use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::test]
async fn unix_timestamp_without_arguments_returns_current_epoch_seconds() {
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock should be after epoch")
        .as_secs() as i64;
    let batches = NativeSession::new()
        .sql("SELECT unix_timestamp() AS now")
        .await
        .expect("zero-argument unix_timestamp should plan")
        .collect()
        .await
        .expect("zero-argument unix_timestamp should execute");
    let after = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock should be after epoch")
        .as_secs() as i64;

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Int64);
    }
    let now = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_timestamp should return BIGINT");
    assert!((before..=after).contains(&now.value(0)));
}
