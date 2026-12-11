use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use engine_sql::{NativeSession, SparkSessionOptions};

fn string_at(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        let values = array.as_any().downcast_ref::<StringViewArray>().unwrap();
        (!values.is_null(row)).then(|| values.value(row))
    }
}

#[tokio::test]
async fn date_format_ntz_preserves_java_datetime_fields_and_rejects_zone_fields() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Los_Angeles".into()),
        ..SparkSessionOptions::default()
    });
    session
        .set_spark_config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .expect("set NTZ timestamp type");

    let batches = session
        .sql(
            "SELECT date_format(\
                make_timestamp_ntz(DATE '2024-03-05', TIME '21:07:09.123'), \
                'yyyy-MM-dd HH:mm:ss.SSS') AS formatted",
        )
        .await
        .expect("date_format should plan")
        .collect()
        .await
        .expect("date_format should format NTZ wall-clock fields");
    assert_eq!(
        string_at(batches[0].column(0).as_ref(), 0),
        Some("2024-03-05 21:07:09.123")
    );

    // Spark formats zone patterns on NTZ with the session timezone offset.
    let batches = session
        .sql(
            "SELECT date_format(\
                to_timestamp_ntz('2024-03-05 21:07:09', 'yyyy-MM-dd HH:mm:ss'), \
                'yyyy-MM-dd HH:mm:ss XXX')",
        )
        .await
        .expect("zone-pattern query should plan")
        .collect()
        .await
        .expect("NTZ zone-pattern formatting uses the session timezone");
    assert_eq!(
        string_at(batches[0].column(0).as_ref(), 0),
        Some("2024-03-05 21:07:09 -08:00")
    );
}
