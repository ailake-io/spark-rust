use datafusion::arrow::array::{Array, Decimal128Array, Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn zero_null_functions_preserve_numeric_values_nulls_and_signed_zero() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "WITH input(i, d) AS (VALUES \
                 (CAST(0 AS INT), CAST('-0.0' AS DOUBLE)), \
                 (CAST(NULL AS INT), CAST('NaN' AS DOUBLE)), \
                 (CAST(4 AS INT), CAST(NULL AS DOUBLE))) \
             SELECT nullifzero(i) AS null_if_zero, zeroifnull(i) AS zero_if_null, \
                    nullifzero(d) AS double_null_if_zero, zeroifnull(d) AS double_zero_if_null \
             FROM input",
        )
        .await
        .expect("zero/null functions should plan")
        .collect()
        .await
        .expect("zero/null functions should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert_eq!(batch.column(2).data_type(), &DataType::Float64);
    assert_eq!(batch.column(3).data_type(), &DataType::Float64);

    let null_if_zero = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT result");
    let zero_if_null = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT result");
    assert_eq!(null_if_zero.null_count(), 2);
    assert_eq!(null_if_zero.value(2), 4);
    assert_eq!(zero_if_null.values(), &[0, 0, 4]);

    let double_null_if_zero = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("DOUBLE result");
    let double_zero_if_null = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("DOUBLE result");
    assert!(double_null_if_zero.is_null(0));
    assert!(double_null_if_zero.value(1).is_nan());
    assert!(double_null_if_zero.is_null(2));
    assert_eq!(double_zero_if_null.value(0).to_bits(), (-0.0_f64).to_bits());
    assert!(double_zero_if_null.value(1).is_nan());
    assert_eq!(double_zero_if_null.value(2), 0.0);
}

#[tokio::test]
async fn zero_null_functions_keep_decimal_precision_and_scale() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT nullifzero(CAST(0 AS DECIMAL(8, 2))) AS null_decimal, \
                    zeroifnull(CAST(NULL AS DECIMAL(8, 2))) AS zero_decimal",
        )
        .await
        .expect("decimal zero/null functions should plan")
        .collect()
        .await
        .expect("decimal zero/null functions should execute");

    let batch = &batches[0];
    let expected_type = DataType::Decimal128(8, 2);
    assert_eq!(batch.column(0).data_type(), &expected_type);
    assert_eq!(batch.column(1).data_type(), &expected_type);
    let null_decimal = batch
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("DECIMAL result");
    let zero_decimal = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("DECIMAL result");
    assert!(null_decimal.is_null(0));
    assert_eq!(zero_decimal.value(0), 0);
}
