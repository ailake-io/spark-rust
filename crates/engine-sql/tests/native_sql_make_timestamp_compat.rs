use datafusion::arrow::array::{Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::NativeSession;

#[tokio::test]
async fn make_timestamp_date_time_overload_stays_ltz_when_default_is_ntz() {
    let session = NativeSession::new();
    // The LTZ type carries the session time zone; pin it so the test does
    // not depend on the machine's TZ.
    session
        .set_spark_config("spark.sql.session.timeZone", "America/Sao_Paulo")
        .expect("set session time zone");
    session
        .set_spark_config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .expect("set timestamp type");

    let batches = session
        .sql(
            "SELECT \
                make_timestamp(DATE '2014-12-28', TIME '06:30:45.887', 'America/Los_Angeles') AS from_date_time, \
                make_timestamp(2014, 12, 28, 6, 30, 45.887) AS from_fields",
        )
        .await
        .expect("make_timestamp overloads should plan")
        .collect()
        .await
        .expect("make_timestamp overloads should execute");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("America/Sao_Paulo".into()))
    );
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let from_date_time = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date/time overload should return LTZ timestamp");
    assert_eq!(from_date_time.value(0), 1_419_777_045_887_000);
}
