use engine_sql::NativeSession;

#[test]
fn case_sensitive_config_defaults_false_and_accepts_boolean_updates() {
    let session = NativeSession::new();
    assert_eq!(
        session
            .get_spark_config("spark.sql.caseSensitive")
            .as_deref(),
        Some("false")
    );

    session
        .set_spark_config("spark.sql.caseSensitive", "true")
        .expect("true should be accepted");
    assert_eq!(
        session
            .get_spark_config("spark.sql.caseSensitive")
            .as_deref(),
        Some("true")
    );

    session
        .set_spark_config("spark.sql.caseSensitive", "FALSE")
        .expect("boolean values should be case-insensitive");
    assert_eq!(
        session
            .get_spark_config("spark.sql.caseSensitive")
            .as_deref(),
        Some("false")
    );

    let error = session
        .set_spark_config("spark.sql.caseSensitive", "yes")
        .expect_err("non-boolean values should fail");
    assert!(error.to_string().contains("Invalid boolean value"));
}
