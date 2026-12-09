use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use engine_sql::NativeSession;

async fn assert_try_add_behavior(ansi_enabled: &str) {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", ansi_enabled)
        .expect("ANSI mode should be configurable");
    let batches = session
        .sql(
            "SELECT \
                try_add(CAST(2147483647 AS INT), CAST(1 AS INT)) AS int_overflow, \
                try_add(CAST(2 AS INT), CAST(3 AS INT)) AS int_sum, \
                try_add(CAST(NULL AS INT), CAST(1 AS INT)) AS null_operand, \
                try_add(CAST(9223372036854775807 AS BIGINT), CAST(1 AS BIGINT)) AS bigint_overflow",
        )
        .await
        .expect("try_add SQL should plan")
        .collect()
        .await
        .expect("try_add should return NULL on overflow in either ANSI mode");

    let batch = &batches[0];
    let int_results = batch
        .columns()
        .iter()
        .take(3)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT operands should preserve INT result type")
        })
        .collect::<Vec<_>>();
    let bigint_overflow = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("BIGINT operands should preserve BIGINT result type");

    assert!(int_results[0].is_null(0));
    assert_eq!(int_results[1].value(0), 5);
    assert!(int_results[2].is_null(0));
    assert!(bigint_overflow.is_null(0));
}

#[tokio::test]
async fn try_add_overflow_is_null_with_ansi_mode_enabled_or_disabled() {
    assert_try_add_behavior("false").await;
    assert_try_add_behavior("true").await;
}
