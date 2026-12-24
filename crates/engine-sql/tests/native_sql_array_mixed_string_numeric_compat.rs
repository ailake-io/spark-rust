use datafusion::arrow::array::{Array, Float64Array, Int64Array, ListArray, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_coerces_mixed_string_and_numeric_values_like_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(array('1', 1)) AS integer_type, array('1', 1) AS integer_values, \
                    typeof(array('1', 1.0)) AS double_type, array('1', 1.0) AS double_values, \
                    typeof(array('1', CAST(1 AS DECIMAL(5, 2)))) AS decimal_type",
        )
        .await
        .expect("mixed array should plan")
        .collect()
        .await
        .expect("mixed array should execute");

    let batch = &batches[0];
    let integer_type = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("typeof should return STRING")
        .value(0);
    assert_eq!(integer_type, "array<bigint>");

    let integer_values = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("integer array should return an array");
    assert_eq!(
        integer_values
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Spark widens STRING + INT to BIGINT")
            .values(),
        &[1, 1]
    );

    let double_type = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("typeof should return STRING")
        .value(0);
    assert_eq!(double_type, "array<double>");
    let double_values = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("double array should return an array");
    assert_eq!(
        double_values
            .values()
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Spark widens STRING + FLOAT/DECIMAL to DOUBLE")
            .values(),
        &[1.0, 1.0]
    );
    let decimal_type = batch
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("typeof should return STRING")
        .value(0);
    assert_eq!(decimal_type, "array<double>");
}

#[tokio::test]
async fn array_string_cast_uses_spark_ansi_error_for_malformed_numeric_text() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "true")
        .expect("enable ANSI casting");
    let error = match session.sql("SELECT array('a', 1)").await {
        Err(error) => error,
        Ok(query) => query
            .collect()
            .await
            .expect_err("malformed string to BIGINT must fail in ANSI mode"),
    };
    assert!(
        error.to_string().to_ascii_lowercase().contains("cast"),
        "malformed array element should fail as a cast: {error}"
    );
}
