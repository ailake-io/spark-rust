use datafusion::arrow::array::{Array, Decimal128Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn try_arithmetic_preserves_spark_decimal_types_and_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_add(CAST(1.20 AS DECIMAL(5, 2)), CAST(2.30 AS DECIMAL(5, 2))) AS added, \
                try_subtract(CAST(2.30 AS DECIMAL(5, 2)), CAST(1.20 AS DECIMAL(5, 2))) AS subtracted, \
                try_multiply(CAST(1.20 AS DECIMAL(5, 2)), CAST(2.00 AS DECIMAL(5, 2))) AS multiplied, \
                try_mod(CAST(5.50 AS DECIMAL(5, 2)), CAST(2.00 AS DECIMAL(5, 2))) AS remainder, \
                try_add(CAST(1 AS INT), CAST(2.50 AS DECIMAL(5, 2))) AS mixed, \
                try_mod(CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)), CAST(2 AS INT)) AS large_remainder, \
                try_add(CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)), \
                        CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0))) AS overflow",
        )
        .await
        .expect("decimal try arithmetic should plan")
        .collect()
        .await
        .expect("decimal try arithmetic should execute");

    let batch = &batches[0];
    for (column, expected_type) in [
        (0, DataType::Decimal128(6, 2)),
        (1, DataType::Decimal128(6, 2)),
        (2, DataType::Decimal128(11, 4)),
        (3, DataType::Decimal128(5, 2)),
        (4, DataType::Decimal128(13, 2)),
        (5, DataType::Decimal128(10, 0)),
        (6, DataType::Decimal128(38, 0)),
    ] {
        assert_eq!(batch.column(column).data_type(), &expected_type);
    }
    let value = |column: usize| {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimal try arithmetic should return DECIMAL128")
    };
    assert_eq!(value(0).value(0), 350);
    assert_eq!(value(1).value(0), 110);
    assert_eq!(value(2).value(0), 24_000);
    assert_eq!(value(3).value(0), 150);
    assert_eq!(value(4).value(0), 350);
    assert_eq!(value(5).value(0), 1);
    assert!(value(6).is_null(0));
}
