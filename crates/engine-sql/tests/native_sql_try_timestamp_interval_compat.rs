use chrono::NaiveDate;
use datafusion::arrow::array::{Array, IntervalDayTimeArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, IntervalDayTimeType, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

fn micros(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
    NaiveDate::from_ymd_opt(year, month, day)
        .expect("valid test date")
        .and_hms_opt(hour, minute, 0)
        .expect("valid test time")
        .and_utc()
        .timestamp_micros()
}

#[tokio::test]
async fn try_add_and_subtract_support_timestamps_and_intervals() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.session.timeZone", "UTC")
        .expect("set session timezone");
    let batches = session
        .sql(
            "SELECT \
                try_add(TIMESTAMP '2024-01-31 23:30:00', \
                       spark_interval_year_month(1)) AS add_month, \
                try_add(spark_interval_year_month(1), \
                       TIMESTAMP '2024-01-31 23:30:00') AS reversed_add_month, \
                try_subtract(TIMESTAMP '2024-03-31 23:30:00', \
                             spark_interval_year_month(1)) AS subtract_month, \
                try_add(TIMESTAMP '2024-01-31 23:30:00', \
                       spark_interval_day_time(86400000)) AS add_day, \
                try_add(TIMESTAMP '2024-01-31 23:30:00', \
                       INTERVAL '1' MONTH) AS add_calendar_interval, \
                try_add(TIMESTAMP '2024-01-31 23:30:00', \
                       spark_interval_year_month(CAST(NULL AS INT))) AS null_interval",
        )
        .await
        .expect("timestamp try arithmetic should plan")
        .collect()
        .await
        .expect("timestamp try arithmetic should execute");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(
            field.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("timestamp arithmetic should preserve TIMESTAMP")
        })
        .collect::<Vec<_>>();
    assert_eq!(columns[0].value(0), micros(2024, 2, 29, 23, 30));
    assert_eq!(columns[1].value(0), micros(2024, 2, 29, 23, 30));
    assert_eq!(columns[2].value(0), micros(2024, 2, 29, 23, 30));
    assert_eq!(columns[3].value(0), micros(2024, 2, 1, 23, 30));
    assert_eq!(columns[4].value(0), micros(2024, 2, 29, 23, 30));
    assert!(columns[5].is_null(0));
}

#[tokio::test]
async fn timestamp_day_interval_uses_session_timezone_across_dst() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.session.timeZone", "America/Los_Angeles")
        .expect("set session timezone");
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "one_day",
            DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime),
            false,
        ),
    ]));
    let input = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(
                TimestampMicrosecondArray::from(vec![micros(2024, 3, 9, 20, 0)])
                    .with_timezone("UTC"),
            ),
            Arc::new(IntervalDayTimeArray::from(vec![Some(
                IntervalDayTimeType::make_value(1, 0),
            )])),
        ],
    )
    .expect("timestamp input batch");
    session
        .register_batch("timestamp_intervals", input)
        .expect("register timestamp input");
    let batches = session
        .sql("SELECT try_add(ts, one_day) AS next_local_day FROM timestamp_intervals")
        .await
        .expect("timestamp day interval should plan")
        .collect()
        .await
        .expect("timestamp day interval should execute");

    let batch = &batches[0];
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("timestamp interval result should remain TIMESTAMP");
    // Noon on March 10 is PDT (UTC-7), after the spring DST transition.
    assert_eq!(result.value(0), micros(2024, 3, 10, 19, 0));
}
