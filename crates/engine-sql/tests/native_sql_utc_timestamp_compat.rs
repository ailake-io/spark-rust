use datafusion::arrow::array::{
    Array, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::{NativeSession, SparkSessionOptions};

fn timestamp_micros(column: &dyn Array) -> i64 {
    match column.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            column
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .expect("timestamp seconds")
                .value(0)
                * 1_000_000
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            column
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("timestamp milliseconds")
                .value(0)
                * 1_000
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => column
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("timestamp microseconds")
            .value(0),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            column
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("timestamp nanoseconds")
                .value(0)
                / 1_000
        }
        other => panic!("expected timestamp output, got {other:?}"),
    }
}

#[tokio::test]
async fn utc_timestamp_converters_cover_zones_dst_and_nulls() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT \
                from_utc_timestamp(TIMESTAMP '2021-01-15 12:00:00', 'Asia/Tokyo') AS tokyo_winter, \
                from_utc_timestamp(TIMESTAMP '2021-01-15 12:00:00', 'America/Los_Angeles') AS la_winter, \
                from_utc_timestamp(TIMESTAMP '2021-07-15 12:00:00', 'America/Los_Angeles') AS la_summer, \
                from_utc_timestamp(TIMESTAMP '2021-03-14 09:59:59', 'America/Los_Angeles') AS before_gap, \
                from_utc_timestamp(TIMESTAMP '2021-03-14 10:00:00', 'America/Los_Angeles') AS after_gap, \
                to_utc_timestamp(TIMESTAMP '2021-01-15 12:00:00', 'America/Los_Angeles') AS local_winter, \
                to_utc_timestamp(TIMESTAMP '2021-07-15 12:00:00', 'America/Los_Angeles') AS local_summer, \
                to_utc_timestamp(TIMESTAMP '2021-11-07 01:30:00', 'America/Los_Angeles') AS overlap, \
                to_utc_timestamp(TIMESTAMP '2021-03-14 02:30:00', 'America/Los_Angeles') AS gap, \
                from_utc_timestamp(CAST(NULL AS TIMESTAMP), 'Asia/Tokyo') AS null_from, \
                to_utc_timestamp(CAST(NULL AS TIMESTAMP), 'America/Los_Angeles') AS null_to",
        )
        .await
        .expect("UTC timestamp conversions should plan")
        .collect()
        .await
        .expect("UTC timestamp conversions should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 11);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::Timestamp(_, _)));
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| timestamp_micros(column.as_ref()))
        .collect::<Vec<_>>();

    // In UTC session time, the Spark functions shift the timestamp's wall-clock value by
    // the zone offset applicable at the source instant. Los Angeles changes from UTC-8 to
    // UTC-7 at the spring transition.
    assert_eq!(values[0], 1_610_712_000_000_000 + 9 * 3_600_000_000);
    assert_eq!(values[1], 1_610_712_000_000_000 - 8 * 3_600_000_000);
    assert_eq!(values[2], 1_626_350_400_000_000 - 7 * 3_600_000_000);
    assert_eq!(values[3], 1_615_715_999_000_000 - 8 * 3_600_000_000);
    assert_eq!(values[4], 1_615_716_000_000_000 - 7 * 3_600_000_000);

    assert_eq!(values[5], 1_610_712_000_000_000 + 8 * 3_600_000_000);
    assert_eq!(values[6], 1_626_350_400_000_000 + 7 * 3_600_000_000);
    // Spark resolves the repeated local 01:30 to the earlier (daylight) offset.
    assert_eq!(values[7], 1_636_248_600_000_000 + 7 * 3_600_000_000);
    // Spark advances a nonexistent 02:30 through the DST gap to 03:30.
    assert_eq!(values[8], 1_615_689_000_000_000 + 8 * 3_600_000_000);
    assert!(batch.column(9).is_null(0));
    assert!(batch.column(10).is_null(0));
}
