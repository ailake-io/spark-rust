use datafusion::arrow::array::Float64Array;
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn standard_deviation_and_variance_match_spark_population_and_sample_rules() {
    let batches = NativeSession::new()
        .sql(
            "SELECT stddev(value) AS sample_stddev, \
                    stddev_samp(value) AS sample_stddev_alias, \
                    stddev_pop(value) AS population_stddev, \
                    var_samp(value) AS sample_variance, \
                    var_pop(value) AS population_variance, \
                    variance(value) AS variance_alias, \
                    std(value) AS std_alias \
             FROM VALUES (1), (CAST(NULL AS INT)), (3) AS t(value)",
        )
        .await
        .expect("variance aggregates should plan")
        .collect()
        .await
        .expect("variance aggregates should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Float64);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("variance aggregates return DOUBLE")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert!((values[0] - 2.0_f64.sqrt()).abs() < 1e-12);
    assert_eq!(values[0], values[1]);
    assert_eq!(values[2], 1.0);
    assert_eq!(values[3], 2.0);
    assert_eq!(values[4], 1.0);
    assert_eq!(values[5], values[3]);
    assert_eq!(values[6], values[0]);
}

#[tokio::test]
async fn sample_and_population_variance_return_null_for_empty_inputs() {
    let batches = NativeSession::new()
        .sql(
            "SELECT stddev(value) AS sample_stddev, stddev_pop(value) AS population_stddev \
             FROM VALUES (1) AS t(value) WHERE false",
        )
        .await
        .expect("empty variance should plan")
        .collect()
        .await
        .expect("empty variance should execute");

    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));
}
