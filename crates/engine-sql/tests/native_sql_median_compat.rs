use datafusion::arrow::array::{Array, Decimal128Array, Float64Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn median_matches_spark_numeric_interpolation_and_null_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(value) AS median_value, median(decimal_value) AS decimal_median \
             FROM VALUES (0, CAST('1.20' AS DECIMAL(5, 2))), \
                         (10, CAST('2.30' AS DECIMAL(5, 2))), \
                         (CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2))) \
             AS t(value, decimal_value)",
        )
        .await
        .expect("numeric median should plan")
        .collect()
        .await
        .expect("numeric median should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    let median = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("median(INT) returns DOUBLE");
    assert_eq!(median.value(0), 5.0);

    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(5, 2));
    let decimal_median = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("median(DECIMAL) preserves its decimal type");
    assert_eq!(decimal_median.value(0), 175);
}

#[tokio::test]
async fn median_returns_typed_null_for_empty_or_all_null_input() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(value) AS median_value \
             FROM (SELECT CAST(NULL AS INT) AS value WHERE FALSE)",
        )
        .await
        .expect("empty median should plan")
        .collect()
        .await
        .expect("empty median should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    let median = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("median(INT) returns DOUBLE");
    assert_eq!(median.len(), 1);
    assert!(median.is_null(0));

    let all_null = NativeSession::new()
        .sql("SELECT median(value) FROM VALUES (CAST(NULL AS INT)) AS t(value)")
        .await
        .expect("all-NULL median should plan")
        .collect()
        .await
        .expect("all-NULL median should execute");
    assert!(all_null[0].column(0).is_null(0));
}
