use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::{NativeSession, SparkSessionOptions};

fn string_values(array: &dyn Array) -> Vec<Option<&str>> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (0..values.len())
            .map(|row| (!values.is_null(row)).then(|| values.value(row)))
            .collect()
    } else {
        let values = array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("from_unixtime should return a string array");
        (0..values.len())
            .map(|row| (!values.is_null(row)).then(|| values.value(row)))
            .collect()
    }
}

#[tokio::test]
async fn from_unixtime_formats_epoch_negative_large_and_null_values() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            r#"SELECT
                from_unixtime(seconds) AS default_format,
                from_unixtime(seconds, 'yyyy/MM/dd HH:mm') AS custom_format
             FROM VALUES
                (CAST(-1 AS BIGINT)),
                (CAST(0 AS BIGINT)),
                (CAST(1 AS BIGINT)),
                (CAST(1609459200 AS BIGINT)),
                (CAST(253402300799 AS BIGINT)),
                (CAST(NULL AS BIGINT))
             AS t(seconds)"#,
        )
        .await
        .expect("from_unixtime should plan for BIGINT seconds and optional format")
        .collect()
        .await
        .expect("from_unixtime should format epoch, negative and large seconds");

    let rows = batches
        .iter()
        .flat_map(|batch| {
            assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
            assert_eq!(batch.column(1).data_type(), &DataType::Utf8);
            let default_format = string_values(batch.column(0).as_ref());
            let custom_format = string_values(batch.column(1).as_ref());
            default_format.into_iter().zip(custom_format)
        })
        .collect::<Vec<_>>();

    assert_eq!(
        rows,
        [
            (Some("1969-12-31 23:59:59"), Some("1969/12/31 23:59")),
            (Some("1970-01-01 00:00:00"), Some("1970/01/01 00:00")),
            (Some("1970-01-01 00:00:01"), Some("1970/01/01 00:00")),
            (Some("2021-01-01 00:00:00"), Some("2021/01/01 00:00")),
            (Some("9999-12-31 23:59:59"), Some("9999/12/31 23:59")),
            (None, None),
        ]
    );
}

#[tokio::test]
async fn from_unixtime_uses_the_spark_session_timezone_and_null_format() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Los_Angeles".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            r#"SELECT
                from_unixtime(CAST(1609461000 AS BIGINT), 'yyyy-MM-dd HH:mm:ss XXX') AS local_time,
                from_unixtime(CAST(1609461000 AS BIGINT), CAST(NULL AS STRING)) AS null_format"#,
        )
        .await
        .expect("from_unixtime should plan with a Spark session timezone")
        .collect()
        .await
        .expect("from_unixtime should apply the session timezone");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
    assert_eq!(batch.column(1).data_type(), &DataType::Utf8);
    assert_eq!(
        string_values(batch.column(0).as_ref()),
        [Some("2020-12-31 16:30:00 -08:00")]
    );
    assert_eq!(string_values(batch.column(1).as_ref()), [None]);
}
