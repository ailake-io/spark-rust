use datafusion::arrow::array::{Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::{NativeSession, SparkSessionOptions};

#[tokio::test]
async fn date_input_uses_ltz_session_timezone_by_default() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        ..SparkSessionOptions::default()
    });

    let batches = session
        .sql(
            "SELECT \
                date_trunc('MONTH', DATE '2015-03-05') AS from_date, \
                date_trunc('YEAR', '2015-03-05T09:32:05.359') AS from_string",
        )
        .await
        .expect("date_trunc should accept a DATE input")
        .collect()
        .await
        .expect("DATE input should be converted to an LTZ timestamp");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    let date_values = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc DATE result should be a timestamp");
    assert_eq!(date_values.value(0), 1_425_168_000_000_000);
    let string_values = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc STRING result should be an LTZ timestamp");
    assert_eq!(string_values.value(0), 1_420_070_400_000_000);
}

#[tokio::test]
async fn date_input_uses_ntz_wall_clock_when_configured() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Los_Angeles".into()),
        ..SparkSessionOptions::default()
    });
    let default_batches = session
        .sql("SELECT date_trunc('YEAR', DATE '2015-03-05') AS value")
        .await
        .expect("default timestamp type should plan")
        .collect()
        .await
        .expect("default timestamp type should execute");
    assert_eq!(
        default_batches[0].column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("America/Los_Angeles".into()))
    );

    session
        .set_spark_config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .expect("change timestamp type to NTZ after planning a LTZ query");

    let batches = session
        .sql(
            "SELECT \
                date_trunc('YEAR', DATE '2015-03-05') AS from_date, \
                date_trunc('YEAR', '2015-03-05T09:32:05.359') AS from_string",
        )
        .await
        .expect("date_trunc should accept a DATE input")
        .collect()
        .await
        .expect("DATE input should be converted to an NTZ timestamp");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let date_values = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc DATE result should be a timestamp");
    assert_eq!(date_values.value(0), 1_420_070_400_000_000);
    let string_values = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc STRING result should be an NTZ timestamp");
    assert_eq!(string_values.value(0), 1_420_070_400_000_000);
}
