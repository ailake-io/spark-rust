use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn try_mod_minimum_value_by_negative_one_returns_zero() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_mod(CAST('-2147483648' AS INT), CAST(-1 AS INT)) AS int_remainder, \
                try_mod(CAST('-9223372036854775808' AS BIGINT), CAST(-1 AS BIGINT)) AS bigint_remainder",
        )
        .await
        .expect("try_mod SQL should plan")
        .collect()
        .await
        .expect("minimum-value remainder should not overflow in Spark semantics");

    let batch = &batches[0];
    let int_result = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT operands should preserve INT result type");
    let bigint_result = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("BIGINT operands should preserve BIGINT result type");

    assert!(!int_result.is_null(0));
    assert_eq!(int_result.value(0), 0);
    assert!(!bigint_result.is_null(0));
    assert_eq!(bigint_result.value(0), 0);
}
