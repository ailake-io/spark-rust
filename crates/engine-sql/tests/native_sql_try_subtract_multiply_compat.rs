use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use engine_sql::NativeSession;

async fn assert_try_arithmetic(ansi_enabled: &str) {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", ansi_enabled)
        .expect("ANSI mode should be configurable");
    let batches = session
        .sql(
            "SELECT \
                try_subtract(CAST(-2147483648 AS INT), CAST(1 AS INT)) AS int_underflow, \
                try_subtract(CAST(7 AS INT), CAST(3 AS INT)) AS int_difference, \
                try_subtract(CAST(NULL AS INT), CAST(3 AS INT)) AS subtract_null, \
                try_multiply(CAST(2147483647 AS INT), CAST(2 AS INT)) AS int_overflow, \
                try_multiply(CAST(6 AS INT), CAST(-7 AS INT)) AS int_product, \
                try_multiply(CAST(-9223372036854775808 AS BIGINT), CAST(-1 AS BIGINT)) AS long_overflow, \
                try_subtract(CAST(9223372036854775807 AS BIGINT), CAST(-1 AS BIGINT)) AS long_subtract_overflow, \
                try_multiply(CAST(NULL AS BIGINT), CAST(2 AS BIGINT)) AS multiply_null",
        )
        .await
        .expect("try_subtract/try_multiply SQL should plan")
        .collect()
        .await
        .expect("integer overflow should produce NULL in either ANSI mode");

    let batch = &batches[0];
    for index in 0..5 {
        assert_eq!(
            batch.column(index).data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
    }
    let int_results = batch
        .columns()
        .iter()
        .take(5)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT operands should preserve INT result type")
        })
        .collect::<Vec<_>>();
    assert!(int_results[0].is_null(0));
    assert_eq!(int_results[1].value(0), 4);
    assert!(int_results[2].is_null(0));
    assert!(int_results[3].is_null(0));
    assert_eq!(int_results[4].value(0), -42);

    for column in batch.columns().iter().skip(5) {
        assert_eq!(
            column.data_type(),
            &datafusion::arrow::datatypes::DataType::Int64
        );
        let values = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("BIGINT operands should preserve BIGINT result type");
        assert!(values.is_null(0));
    }
}

#[tokio::test]
async fn try_subtract_and_multiply_overflow_are_null_with_ansi_on_or_off() {
    assert_try_arithmetic("false").await;
    assert_try_arithmetic("true").await;
}
