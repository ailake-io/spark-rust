use datafusion::arrow::array::{Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn approximate_percentile_aliases_support_scalars_arrays_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                approx_percentile(value, 0.5, 100) AS median, \
                percentile_approx(value, array(0.0, 0.5, 1.0), 100) AS quantiles \
             FROM (VALUES \
                (0), (10), (20), (30), (40), (CAST(NULL AS INT)) \
             ) AS input(value)",
        )
        .await
        .expect("Spark approximate percentile aliases should plan")
        .collect()
        .await
        .expect("Spark approximate percentile aliases should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    let median = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("approx_percentile should preserve the input type");
    assert_eq!(median.value(0), 20);

    let quantiles = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array percentages should return an array");
    assert!(matches!(
        quantiles.data_type(),
        DataType::List(field) if field.data_type() == &DataType::Int32
    ));
    assert_eq!(quantiles.value_length(0), 3);
    let values = quantiles
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("approximate percentile array should preserve input type");
    assert_eq!(values.value(0), 0);
    assert_eq!(values.value(1), 20);
    assert_eq!(values.value(2), 40);
}

#[tokio::test]
async fn approximate_percentile_returns_null_for_all_null_and_empty_groups() {
    let session = NativeSession::new();
    for source in [
        "SELECT percentile_approx(value, 0.5) AS p \
         FROM (VALUES (CAST(NULL AS BIGINT))) AS input(value)",
        "SELECT approx_percentile(value, 0.5) AS p \
         FROM (VALUES (1)) AS input(value) WHERE false",
    ] {
        let batches = session
            .sql(source)
            .await
            .expect("empty approximate percentile should plan")
            .collect()
            .await
            .expect("empty approximate percentile should execute");
        assert!(batches[0].column(0).is_null(0));
    }
}

#[tokio::test]
async fn approximate_percentile_rejects_invalid_percentage_and_accuracy() {
    for source in [
        "SELECT approx_percentile(value, 1.1, 100) \
         FROM (VALUES (1), (2)) AS input(value)",
        "SELECT percentile_approx(value, 0.5, 0) \
         FROM (VALUES (1), (2)) AS input(value)",
    ] {
        let result = NativeSession::new()
            .sql(source)
            .await
            .expect("invalid approximate percentile query should parse")
            .collect()
            .await;
        assert!(result.is_err(), "expected execution error for {source}");
    }
}
