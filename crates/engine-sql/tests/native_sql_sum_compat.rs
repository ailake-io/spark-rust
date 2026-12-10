use datafusion::arrow::array::{Array, Decimal128Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn sum_returns_spark_integral_and_decimal_types_and_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT sum(i) AS integer_sum, sum(d) AS decimal_sum, sum(n) AS null_sum \
             FROM VALUES \
                (CAST(2 AS INT), CAST(1.20 AS DECIMAL(5, 2)), CAST(NULL AS INT)), \
                (CAST(NULL AS INT), CAST(2.30 AS DECIMAL(5, 2)), CAST(NULL AS INT)), \
                (CAST(3 AS INT), CAST(NULL AS DECIMAL(5, 2)), CAST(NULL AS INT)) \
             AS t(i, d, n)",
        )
        .await
        .expect("sum should plan")
        .collect()
        .await
        .expect("sum should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(15, 2));
    assert_eq!(batch.column(2).data_type(), &DataType::Int64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum(INT) returns BIGINT")
            .value(0),
        5
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("sum(DECIMAL) returns DECIMAL")
            .value(0),
        350
    );
    assert!(batch.column(2).is_null(0));
}

#[tokio::test]
async fn sum_returns_null_for_empty_global_input() {
    let batches = NativeSession::new()
        .sql("SELECT sum(value) AS total FROM VALUES (CAST(1 AS INT)) AS t(value) WHERE false")
        .await
        .expect("empty sum should plan")
        .collect()
        .await
        .expect("empty sum should execute");

    assert!(batches[0].column(0).is_null(0));
}
