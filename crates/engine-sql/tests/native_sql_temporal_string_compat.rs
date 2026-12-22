use datafusion::arrow::array::ArrayRef;
use datafusion::common::ScalarValue;
use engine_sql::{NativeSession, SparkSessionOptions};

fn string_value(array: &ArrayRef, row: usize) -> String {
    match ScalarValue::try_from_array(array, row).expect("read result scalar") {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value,
        value => panic!("expected string, received {value:?}"),
    }
}

#[tokio::test]
async fn casts_temporal_values_to_spark_strings() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        timestamp_nanos_types_enabled: true,
        ..SparkSessionOptions::default()
    });
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT \
                CAST(DATE '2024-03-05' AS STRING) AS date_text, \
                CAST(TIME '14:30:00.500000' AS STRING) AS time_text, \
                CAST(TIMESTAMP '2024-03-05 21:07:09.500000' AS STRING) AS ltz_text, \
                CAST(TIMESTAMP_NTZ '2024-03-05 21:07:09.123456789' AS STRING) AS ntz_text",
        )
        .await
        .expect("temporal string casts should plan")
        .collect()
        .await
        .expect("temporal string casts should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| string_value(column, 0))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            "2024-03-05",
            "14:30:00.5",
            "2024-03-05 21:07:09.5",
            "2024-03-05 21:07:09.123456789",
        ]
    );
}

#[tokio::test]
async fn casts_ltz_timestamps_in_the_session_timezone() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Los_Angeles".to_owned()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql("SELECT CAST(timestamp_seconds(1709672829) AS STRING) AS local_text")
        .await
        .expect("LTZ string cast should plan")
        .collect()
        .await
        .expect("LTZ string cast should execute");

    let values = batches[0].column(0).clone();
    assert_eq!(string_value(&values, 0), "2024-03-05 13:07:09");
}

#[tokio::test]
async fn timestamp_functions_and_literals_follow_spark_timestamp_types() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT \
                typeof(to_timestamp('2024-01-02 03:04:05')) AS parsed, \
                typeof(try_to_timestamp('2024-01-02 03:04:05')) AS try_parsed, \
                typeof(to_timestamp_ltz('2024-01-02 03:04:05')) AS explicit_ltz, \
                typeof(to_timestamp_ntz('2024-01-02 03:04:05')) AS explicit_ntz, \
                typeof(TIMESTAMP '2024-01-02 03:04:05') AS literal, \
                typeof(CAST('2024-01-02 03:04:05' AS TIMESTAMP)) AS casted",
        )
        .await
        .expect("timestamp type query should plan")
        .collect()
        .await
        .expect("timestamp type query should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| string_value(column, 0))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            "timestamp",
            "timestamp",
            "timestamp",
            "timestamp_ntz",
            "timestamp",
            "timestamp",
        ]
    );
}

#[tokio::test]
async fn timestamp_type_ntz_setting_controls_default_timestamp_parsers() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        timestamp_type_ntz: true,
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT \
                typeof(to_timestamp('2024-01-02 03:04:05')) AS parsed, \
                typeof(try_to_timestamp('2024-01-02 03:04:05')) AS try_parsed, \
                typeof(to_timestamp_ltz('2024-01-02 03:04:05')) AS explicit_ltz, \
                typeof(to_timestamp_ntz('2024-01-02 03:04:05')) AS explicit_ntz, \
                typeof(TIMESTAMP '2024-01-02 03:04:05') AS literal, \
                typeof(CAST('2024-01-02 03:04:05' AS TIMESTAMP)) AS casted",
        )
        .await
        .expect("timestamp type query should plan")
        .collect()
        .await
        .expect("timestamp type query should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| string_value(column, 0))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            "timestamp_ntz",
            "timestamp_ntz",
            "timestamp",
            "timestamp_ntz",
            "timestamp_ntz",
            "timestamp_ntz",
        ]
    );
}

#[tokio::test]
async fn utc_timestamp_functions_return_ltz_for_string_inputs() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT \
                typeof(from_utc_timestamp('2016-08-31', 'Asia/Seoul')) AS from_type, \
                typeof(to_utc_timestamp('2016-08-31', 'Asia/Seoul')) AS to_type, \
                CAST(from_utc_timestamp('2016-08-31', 'Asia/Seoul') AS STRING) AS from_text, \
                CAST(to_utc_timestamp('2016-08-31', 'Asia/Seoul') AS STRING) AS to_text",
        )
        .await
        .expect("UTC timestamp query should plan")
        .collect()
        .await
        .expect("UTC timestamp query should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| string_value(column, 0))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            "timestamp",
            "timestamp",
            "2016-08-31 09:00:00",
            "2016-08-30 15:00:00",
        ]
    );
}

#[tokio::test]
async fn casts_interval_values_to_spark_strings() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                CAST(make_ym_interval(1, 2) AS STRING) AS year_month, \
                CAST(make_dt_interval(1, 12, 30, 01.001001) AS STRING) AS day_time, \
                CAST(make_dt_interval(2) AS STRING) AS whole_days, \
                CAST(make_interval(100, 11, 1, 1, 12, 30, 01.001001) AS STRING) AS composite, \
                CAST(make_interval(0, 1, 0, 1, 0, 0, 100.000001) AS STRING) AS sparse, \
                CAST(abs(INTERVAL -'1-1' YEAR TO MONTH) AS STRING) AS absolute, \
                CAST(try_divide(INTERVAL 2 MONTH, 2) AS STRING) AS divided, \
                CAST(try_add(INTERVAL 1 YEAR, INTERVAL 2 YEAR) AS STRING) AS added_year, \
                CAST(try_subtract(INTERVAL 2 YEAR, INTERVAL 1 YEAR) AS STRING) AS subtracted_year, \
                CAST(try_add(INTERVAL 1 MONTH, INTERVAL 2 MONTH) AS STRING) AS added_month",
        )
        .await
        .expect("interval string casts should plan")
        .collect()
        .await
        .expect("interval string casts should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| string_value(column, 0))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            "INTERVAL '1-2' YEAR TO MONTH",
            "INTERVAL '1 12:30:01.001001' DAY TO SECOND",
            "INTERVAL '2 00:00:00' DAY TO SECOND",
            "100 years 11 months 8 days 12 hours 30 minutes 1.001001 seconds",
            "1 months 1 days 1 minutes 40.000001 seconds",
            "INTERVAL '1-1' YEAR TO MONTH",
            "INTERVAL '0-1' YEAR TO MONTH",
            "INTERVAL '3' YEAR",
            "INTERVAL '1' YEAR",
            "INTERVAL '3' MONTH",
        ]
    );
}

#[tokio::test]
async fn interval_qualifier_survives_outer_string_cast() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(c0), CAST(c0 AS STRING) FROM ( \
                SELECT try_add(INTERVAL 1 YEAR, INTERVAL 2 YEAR) AS c0 \
            ) AS t",
        )
        .await
        .expect("wrapped interval string cast should plan")
        .collect()
        .await
        .expect("wrapped interval string cast should execute");

    assert_eq!(string_value(batches[0].column(0), 0), "interval year");
    assert_eq!(string_value(batches[0].column(1), 0), "INTERVAL '3' YEAR");
}
