use datafusion::arrow::array::{Array, LargeStringArray, StringArray, StringViewArray};
use engine_sql::NativeSession;

fn string_value(array: &dyn Array, row: usize) -> String {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        values.value(row).to_owned()
    } else if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
        values.value(row).to_owned()
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        values.value(row).to_owned()
    } else {
        panic!("expected string-like result, got {}", array.data_type());
    }
}

#[tokio::test]
async fn checked_schema_preserves_time_gate_errors_for_time_outputs() {
    let session = NativeSession::new();
    let error = match session.sql("SELECT current_time() AS now").await {
        Ok(query) => query
            .checked_arrow_schema()
            .expect_err("TIME output must fail schema analysis while disabled"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("[UNSUPPORTED_TIME_TYPE]"),
        "TIME schema error should retain Spark's marker: {error}"
    );
}

#[tokio::test]
async fn disabled_time_gate_distinguishes_typed_literals_from_explicit_casts() {
    let session = NativeSession::new();
    session
        .sql("SELECT date_format(TIME '12:00:00', 'HH') AS hour")
        .await
        .expect("typed TIME literal remains accepted in a string expression")
        .collect()
        .await
        .expect("typed TIME literal query should execute");

    for query in [
        "SELECT date_format(CAST('12:00:00' AS TIME), 'HH') AS hour",
        "SELECT date_format(CAST('12:00:00.123456' AS TIME(6)), 'HH') AS hour",
        "SELECT date_format(CAST('12:00:00.123' AS TIME(3)), 'HH') AS hour",
        "SELECT date_format(TIME('12:00:00'), 'HH') AS hour",
    ] {
        let error = match session.sql(query).await {
            Err(error) => error,
            Ok(dataframe) => dataframe
                .collect()
                .await
                .expect_err("explicit conversion to TIME must fail while disabled"),
        };
        assert!(
            error.to_string().contains("[UNSUPPORTED_TIME_TYPE]"),
            "explicit TIME conversion should retain Spark's marker: {error}"
        );
    }

    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .expect("enable Spark TIME type");
    session
        .sql("SELECT date_format(CAST('12:00:00' AS TIME), 'HH') AS hour")
        .await
        .expect("explicit TIME cast should plan when TIME is enabled")
        .collect()
        .await
        .expect("explicit TIME cast should execute when TIME is enabled");
    session
        .sql("SELECT date_format(CAST('12:00:00.123456' AS TIME(6)), 'HH') AS hour")
        .await
        .expect("TIME(6) cast should plan when TIME is enabled")
        .collect()
        .await
        .expect("TIME(6) cast should execute when TIME is enabled");

    for (precision, expected) in [
        (0, "12:34:56"),
        (1, "12:34:56.1"),
        (2, "12:34:56.12"),
        (3, "12:34:56.123"),
        (4, "12:34:56.1234"),
        (5, "12:34:56.12345"),
        (6, "12:34:56.123456"),
    ] {
        let query = format!(
            "SELECT typeof(CAST('12:34:56.123456789' AS TIME({precision}))) AS kind, \
                    CAST(CAST('12:34:56.123456789' AS TIME({precision})) AS STRING) AS value"
        );
        let batch = session
            .sql(&query)
            .await
            .unwrap_or_else(|error| panic!("TIME({precision}) should plan: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("TIME({precision}) should execute: {error}"))
            .remove(0);
        assert_eq!(
            string_value(batch.column(0).as_ref(), 0),
            format!("time({precision})")
        );
        assert_eq!(string_value(batch.column(1).as_ref(), 0), expected);
    }
}
