use datafusion::arrow::array::{Array, Date32Array};
use engine_sql::NativeSession;

fn date_values(batch: &datafusion::arrow::record_batch::RecordBatch) -> Vec<Option<i32>> {
    let mut values = Vec::new();
    for column in batch.columns() {
        assert_eq!(
            column.data_type(),
            &datafusion::arrow::datatypes::DataType::Date32
        );
        let dates = column
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("to_date should return Spark DATE");
        values.push((!dates.is_null(0)).then(|| dates.value(0)));
    }
    values
}

/// The error of a query that fails when planned or when run.
async fn failure(session: &NativeSession, sql: &str) -> String {
    match session.sql(sql).await {
        Ok(dataframe) => dataframe
            .collect()
            .await
            .expect_err("the query should fail")
            .to_string(),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn to_date_returns_date_for_default_and_explicit_patterns_and_propagates_null() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                to_date('2009-07-30 04:17:52') AS default_pattern, \
                to_date('2016/12/31', 'yyyy/MM/dd') AS explicit_pattern, \
                to_date(CAST(NULL AS STRING), 'yyyy/MM/dd') AS null_input",
        )
        .await
        .expect("to_date should plan")
        .collect()
        .await
        .expect("valid and NULL inputs should execute");
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let expected = [
        Some((chrono::NaiveDate::from_ymd_opt(2009, 7, 30).unwrap() - epoch).num_days() as i32),
        Some((chrono::NaiveDate::from_ymd_opt(2016, 12, 31).unwrap() - epoch).num_days() as i32),
        None,
    ];
    assert_eq!(date_values(&batches[0]), expected);
}

#[tokio::test]
async fn to_date_invalid_input_obeys_ansi_and_non_ansi_modes() {
    let session = NativeSession::new();
    assert_eq!(
        session
            .get_spark_config("spark.sql.ansi.enabled")
            .as_deref(),
        Some("true")
    );
    let invalid = session.sql("SELECT to_date('2023-02-29')").await;
    let error = match invalid {
        Ok(dataframe) => dataframe
            .collect()
            .await
            .expect_err("ANSI parsing should fail"),
        Err(error) => error,
    };
    assert!(error.to_string().to_ascii_lowercase().contains("date"));

    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("disable ANSI mode");
    let batches = session
        .sql(
            "SELECT \
                to_date('2023-02-29') AS invalid_default, \
                to_date('not a date', 'yyyy/MM/dd') AS invalid_formatted",
        )
        .await
        .expect("non-ANSI invalid inputs should plan")
        .collect()
        .await
        .expect("non-ANSI invalid inputs should become NULL");
    assert_eq!(date_values(&batches[0]), [None, None]);
    // A pattern Spark cannot build fails whatever the ANSI mode.
    let error = failure(&session, "SELECT to_date('2020-01-01', 'invalid pattern')").await;
    assert!(error.contains(
        "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN] You may get a different result due to the upgrading to Spark >= 3.0:\nAll week-based patterns are unsupported since Spark 3.0, detected week-based character: e."
    ));
}

#[tokio::test]
async fn to_date_with_pattern_raises_cannot_parse_timestamp_under_ansi() {
    let session = NativeSession::new();
    let error = failure(&session, "SELECT to_date('2024/01/02', 'yyyy-MM-dd')").await;
    assert!(error.contains(
        "[CANNOT_PARSE_TIMESTAMP] Text '2024/01/02' could not be parsed at index 4. Use `try_to_date` to tolerate invalid input string and return NULL instead. SQLSTATE: 22007"
    ));
}

#[tokio::test]
async fn to_date_two_digit_years_use_the_spark_2000_to_2099_window() {
    let batches = NativeSession::new()
        .sql(
            "SELECT to_date('69-01-02', 'yy-MM-dd') AS year_69, \
                    to_date('68-01-02', 'yy-MM-dd') AS year_68",
        )
        .await
        .expect("two-digit years should plan")
        .collect()
        .await
        .expect("two-digit years should parse");
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let expected = [
        Some((chrono::NaiveDate::from_ymd_opt(2069, 1, 2).unwrap() - epoch).num_days() as i32),
        Some((chrono::NaiveDate::from_ymd_opt(2068, 1, 2).unwrap() - epoch).num_days() as i32),
    ];
    assert_eq!(date_values(&batches[0]), expected);
}
