use datafusion::arrow::array::Float64Array;
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn correlation_and_covariance_skip_rows_with_either_null_operand() {
    let batches = NativeSession::new()
        .sql(
            "SELECT corr(x, y) AS correlation, \
                    covar_samp(x, y) AS sample_covariance, \
                    covar_pop(x, y) AS population_covariance \
             FROM VALUES \
                (1, 2), (3, 6), (4, 8), \
                (2, CAST(NULL AS INT)), \
                (CAST(NULL AS INT), 10) AS t(x, y)",
        )
        .await
        .expect("correlation and covariance should plan")
        .collect()
        .await
        .expect("correlation and covariance should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Float64);
    }
    let value = |column: usize| {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0)
    };
    assert!((value(0) - 1.0).abs() < 1e-12);
    assert!((value(1) - 14.0 / 3.0).abs() < 1e-12);
    assert!((value(2) - 28.0 / 9.0).abs() < 1e-12);
}

#[tokio::test]
async fn correlation_with_zero_variance_is_null_in_spark_4_3() {
    let batches = NativeSession::new()
        .sql(
            "SELECT corr(x, y) AS correlation, \
                    covar_samp(x, y) AS sample_covariance, \
                    covar_pop(x, y) AS population_covariance \
             FROM VALUES (1, 1), (1, 2), (1, 3) AS t(x, y)",
        )
        .await
        .expect("zero-variance correlation should plan")
        .collect()
        .await
        .expect("zero-variance correlation should execute");

    let batch = &batches[0];
    assert!(batch.column(0).is_null(0));
    for column in [1, 2] {
        let values = batch
            .column(column)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("covariance returns DOUBLE");
        assert_eq!(values.value(0), 0.0);
    }
}

#[tokio::test]
async fn correlation_and_sample_covariance_are_null_for_empty_global_input() {
    let batches = NativeSession::new()
        .sql(
            "SELECT corr(x, y) AS correlation, covar_samp(x, y) AS sample_covariance \
             FROM VALUES (1, 2) AS t(x, y) WHERE false",
        )
        .await
        .expect("empty correlation should plan")
        .collect()
        .await
        .expect("empty correlation should execute");

    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));
}
