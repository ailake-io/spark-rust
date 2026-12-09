use datafusion::arrow::array::{Decimal128Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::NativeSession;

#[tokio::test]
async fn timestamp_epoch_constructors_use_spark_units_and_fractional_seconds() {
    let session = NativeSession::new();
    let raw_decimal = session
        .sql("SELECT CAST('9007199254.740993' AS DECIMAL(16, 6)) AS seconds")
        .await
        .expect("decimal input query should plan")
        .collect()
        .await
        .expect("decimal input query should execute");
    let raw = raw_decimal[0]
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("decimal seconds input");
    assert_eq!(raw.value(0), 9_007_199_254_740_993);

    let batches = session
        .sql("SELECT timestamp_micros(1230219000123123) AS micros, timestamp_millis(1230219000123) AS millis, timestamp_seconds(1230219000.125) AS seconds, timestamp_seconds(CAST('9007199254.740993' AS DECIMAL(16, 6))) AS decimal_seconds, timestamp_seconds(-1.125) AS negative_seconds")
        .await
        .expect("timestamp constructor query should plan")
        .collect()
        .await
        .expect("timestamp constructor query should execute");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert!(matches!(
            field.data_type(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_))
        ));
    }
    let micros = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("timestamp_micros output");
    let millis = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("timestamp_millis output");
    let seconds = batch
        .column(2)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("timestamp_seconds output");
    let decimal_seconds = batch
        .column(3)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("decimal timestamp_seconds output");
    let negative_seconds = batch
        .column(4)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("negative timestamp_seconds output");
    assert_eq!(micros.value(0), 1_230_219_000_123_123);
    assert_eq!(millis.value(0), 1_230_219_000_123_000);
    assert_eq!(seconds.value(0), 1_230_219_000_125_000);
    assert_eq!(decimal_seconds.value(0), 9_007_199_254_740_993);
    assert_eq!(negative_seconds.value(0), -1_125_000);
}

#[tokio::test]
async fn timestamp_epoch_constructors_propagate_null() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT timestamp_micros(CAST(NULL AS BIGINT)) AS micros, timestamp_millis(CAST(NULL AS BIGINT)) AS millis, timestamp_seconds(CAST(NULL AS DOUBLE)) AS seconds, timestamp_seconds(CAST('NaN' AS DOUBLE)) AS nan_seconds, timestamp_seconds(CAST('Infinity' AS DOUBLE)) AS infinity_seconds")
        .await
        .expect("null timestamp constructor query should plan")
        .collect()
        .await
        .expect("null timestamp constructor query should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn timestamp_seconds_rejects_decimal_precision_below_microseconds() {
    let session = NativeSession::new();
    let frame = session
        .sql("SELECT timestamp_seconds(CAST('1.0000001' AS DECIMAL(8, 7))) AS timestamp")
        .await
        .expect("decimal timestamp_seconds should plan");
    assert!(frame.collect().await.is_err());
}
