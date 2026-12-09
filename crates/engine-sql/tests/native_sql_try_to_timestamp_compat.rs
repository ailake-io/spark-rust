use datafusion::arrow::array::{Array, TimestampNanosecondArray};
use engine_sql::{NativeSession, SparkSessionOptions};

#[tokio::test]
async fn try_to_timestamp_parses_offsets_and_returns_null_for_bad_or_null_input() {
    let options = SparkSessionOptions {
        time_zone: Some("America/New_York".to_owned()),
        ..SparkSessionOptions::default()
    };
    let session = NativeSession::with_options(options);
    let batches = session
        .sql("SELECT try_to_timestamp('2024-01-02 03:04:05 -0800', 'yyyy-MM-dd HH:mm:ss xx') AS valid_offset, try_to_timestamp('not a timestamp', 'yyyy-MM-dd HH:mm:ss xx') AS invalid_value, try_to_timestamp(CAST(NULL AS STRING), 'yyyy-MM-dd HH:mm:ss xx') AS null_input")
        .await
        .expect("try_to_timestamp should plan")
        .collect()
        .await
        .expect("invalid strings should become NULL rather than fail the query");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let timestamps = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap_or_else(|| {
                    panic!("try_to_timestamp result type is {:?}", column.data_type())
                })
        })
        .collect::<Vec<_>>();
    assert_eq!(timestamps[0].value(0), 1_704_193_445_000_000_000);
    assert!(timestamps[1].is_null(0));
    assert!(timestamps[2].is_null(0));
}
