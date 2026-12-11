use datafusion::arrow::array::{Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::NativeSession;

#[tokio::test]
async fn bare_timestamp_cast_uses_spark_default_microsecond_precision() {
    let session = NativeSession::with_options(engine_sql::SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        ..engine_sql::SparkSessionOptions::default()
    });
    assert_eq!(
        session.get_spark_config("spark.sql.timestampNanosTypes.enabled"),
        Some("false".to_owned())
    );

    let batches = session
        .sql("SELECT CAST('2020-01-02 00:00:00.123456' AS TIMESTAMP) AS cast_ts, TIMESTAMP '2020-01-02 00:00:00.123456' AS literal_ts")
        .await
        .expect("bare TIMESTAMP cast should plan")
        .collect()
        .await
        .expect("bare TIMESTAMP cast should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(
            column.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        let timestamp = column
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("bare TIMESTAMP should use microseconds");
        assert_eq!(timestamp.value(0), 1_577_923_200_123_456);
    }
}
