use engine_sql::NativeSession;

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

    let precision_error = match session
        .sql("SELECT date_format(CAST('12:00:00.123' AS TIME(3)), 'HH') AS hour")
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("Spark rejects TIME(3), even with TIME enabled"),
    };
    assert!(
        precision_error.to_string().contains("TIME(3)"),
        "unsupported precision should name TIME(3): {precision_error}"
    );
}
