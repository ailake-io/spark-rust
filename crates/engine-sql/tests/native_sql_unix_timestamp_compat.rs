use datafusion::arrow::array::{Array, Int64Array, TimestampNanosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::{NativeSession, SparkSessionOptions};
use std::sync::Arc;

fn nanos_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        true,
    )]));
    let instants = TimestampNanosecondArray::from(vec![
        Some(-1),
        Some(1_234_567_899),
        Some(-1_234_567_899),
        None,
    ])
    .with_timezone("UTC");
    RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("nanosecond timestamp input batch should be valid")
}

#[tokio::test]
async fn unix_timestamp_converters_match_spark_units_and_truncate_precision() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("Asia/Tokyo".into()),
        ..SparkSessionOptions::default()
    });
    session
        .register_batch("unix_timestamp_nanos_input", nanos_input())
        .expect("register nanosecond timestamp input");
    let batches = session
        .sql(
            "SELECT unix_micros(instant) AS micros, \
                    unix_millis(instant) AS millis, \
                    unix_seconds(instant) AS seconds \
             FROM unix_timestamp_nanos_input",
        )
        .await
        .expect("unix timestamp conversion query should plan")
        .collect()
        .await
        .expect("unix timestamp conversions should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int64);
    }
    let micros = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_micros returns BIGINT");
    let millis = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_millis returns BIGINT");
    let seconds = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_seconds returns BIGINT");

    // Spark 4.3 uses floor division for pre-epoch values; the session timezone does not
    // shift an LTZ timestamp's UTC epoch count.
    assert_eq!(micros.value(0), -1);
    assert_eq!(millis.value(0), -1);
    assert_eq!(seconds.value(0), -1);
    assert_eq!(micros.value(1), 1_234_567);
    assert_eq!(millis.value(1), 1_234);
    assert_eq!(seconds.value(1), 1);
    assert_eq!(micros.value(2), -1_234_568);
    assert_eq!(millis.value(2), -1_235);
    assert_eq!(seconds.value(2), -2);
    for column in [micros, millis, seconds] {
        assert!(column.is_null(3), "unix timestamp functions propagate NULL");
    }
}
