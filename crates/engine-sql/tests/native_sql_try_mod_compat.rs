use datafusion::arrow::array::{Array, Float64Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn try_mod_returns_spark_remainders_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_mod(7, 3) AS positive_remainder, \
                try_mod(-7, 3) AS negative_remainder, \
                try_mod(1, 0) AS zero_divisor, \
                try_mod(CAST(NULL AS INT), 3) AS null_dividend, \
                try_mod(7, CAST(NULL AS INT)) AS null_divisor, \
                try_mod(CAST(5.5 AS DOUBLE), CAST(2.0 AS DOUBLE)) AS floating_remainder",
        )
        .await
        .expect("try_mod SQL should plan")
        .collect()
        .await
        .expect("try_mod SQL should execute");

    let batch = &batches[0];
    for column in batch.columns().iter().take(5) {
        assert_eq!(
            column.data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
    }
    let remainders = batch
        .columns()
        .iter()
        .take(5)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("integer try_mod should preserve INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(remainders[0].value(0), 1);
    assert_eq!(remainders[1].value(0), -1);
    assert!(remainders[2].is_null(0));
    assert!(remainders[3].is_null(0));
    assert!(remainders[4].is_null(0));
    assert_eq!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("floating try_mod should preserve DOUBLE")
            .value(0),
        1.5
    );
}
