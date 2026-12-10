use datafusion::arrow::array::{Array, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

#[tokio::test]
async fn convert_timezone_uses_session_timezone_and_returns_timestamp_ntz() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.session.timeZone", "America/Los_Angeles")
        .expect("set Spark session timezone");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "source_ts",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        false,
    )]));
    let input = RecordBatch::try_new(
        schema,
        vec![Arc::new(TimestampMicrosecondArray::from(vec![
            1_610_712_000_000_000,
        ]))],
    )
    .expect("timestamp without timezone input batch");
    session
        .register_batch("timezone_input", input)
        .expect("register NTZ input");

    let batches = session
        .sql(
            "SELECT convert_timezone('UTC', source_ts) AS converted, \
                    current_timezone() AS session_timezone FROM timezone_input",
        )
        .await
        .expect("timezone conversion should plan")
        .collect()
        .await
        .expect("timezone conversion should execute");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let converted = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("convert_timezone should return a timestamp without timezone");
    // Noon in Los Angeles is 20:00 UTC on this date.
    assert_eq!(converted.value(0), 1_610_740_800_000_000);

    let timezone = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("current_timezone should return STRING");
    assert_eq!(timezone.value(0), "America/Los_Angeles");
}

#[tokio::test]
async fn convert_timezone_null_and_dst_behavior_matches_spark_in_ansi_modes() {
    for ansi in ["false", "true"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        session
            .set_spark_config("spark.sql.session.timeZone", "Europe/Paris")
            .expect("set session timezone");

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("source_zone", DataType::Utf8, true),
            Field::new("target_zone", DataType::Utf8, false),
            Field::new(
                "source_ts",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ]));
        let input = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(StringArray::from(vec![
                    None,
                    Some("America/New_York"),
                    Some("America/New_York"),
                    Some("UTC"),
                ])),
                Arc::new(StringArray::from(vec!["UTC", "UTC", "UTC", "UTC"])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_609_459_200_000_000),
                    Some(1_615_689_000_000_000),
                    Some(1_636_248_600_000_000),
                    None,
                ])),
            ],
        )
        .expect("timestamp without timezone inputs");
        session
            .register_batch("timezone_cases", input)
            .expect("register timezone test inputs");

        let batches = session
            .sql(
                "SELECT \
                    convert_timezone(source_zone, target_zone, source_ts) AS converted \
                 FROM timezone_cases",
            )
            .await
            .expect("timezone cases should plan")
            .collect()
            .await
            .expect("timezone cases should execute in either ANSI mode");

        let batch = &batches[0];
        assert_eq!(
            batch.column(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("convert_timezone should return timestamp without timezone");

        assert!(
            values.is_null(0),
            "NULL source zone propagates in ANSI={ansi}"
        );
        // Spark's atZone semantics shift the nonexistent 02:30 wall time
        // forward by the one-hour DST gap to 03:30 EDT (07:30 UTC).
        assert_eq!(values.value(1), 1_615_707_000_000_000);
        // During an overlap Spark chooses the earlier offset (EDT, UTC-04:00).
        assert_eq!(values.value(2), 1_636_263_000_000_000);
        assert!(
            values.is_null(3),
            "NULL timestamp propagates in ANSI={ansi}"
        );
    }
}
