use datafusion::arrow::array::{Array, Float64Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn try_divide_always_returns_floating_point_and_nulls_for_zero_or_null() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_divide(3, 2) AS int_division, \
                try_divide(2L, 2L) AS bigint_division, \
                try_divide(-3, 2) AS negative_division, \
                try_divide(1, 0) AS int_zero_divisor, \
                try_divide(1.5, 0.0) AS float_zero_divisor, \
                try_divide(CAST(10.00 AS DECIMAL(5, 2)), CAST(2.0 AS DECIMAL(2, 1))) AS decimal_division, \
                try_divide(CAST(NULL AS INT), 2) AS null_dividend, \
                try_divide(2, CAST(NULL AS INT)) AS null_divisor",
        )
        .await
        .expect("try_divide SQL should plan")
        .collect()
        .await
        .expect("try_divide SQL should execute");

    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Float64);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("try_divide results should be DOUBLE")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 1.5);
    assert_eq!(values[1].value(0), 1.0);
    assert_eq!(values[2].value(0), -1.5);
    assert!(values[3].is_null(0));
    assert!(values[4].is_null(0));
    assert_eq!(values[5].value(0), 5.0);
    assert!(values[6].is_null(0));
    assert!(values[7].is_null(0));
}
