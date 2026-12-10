use datafusion::arrow::array::Decimal128Array;
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn numeric_literals_keep_spark_decimal_precision() {
    let batches = NativeSession::new()
        .sql(
            "SELECT 1000000000000000000000000000000000 AS large_integer, \
                    -1000000000000000000000000000000000 AS negative_large_integer, \
                    1.25 AS fractional_decimal",
        )
        .await
        .expect("Spark decimal literals should plan")
        .collect()
        .await
        .expect("Spark decimal literals should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Decimal128(34, 0));
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(34, 0));
    assert_eq!(batch.column(2).data_type(), &DataType::Decimal128(3, 2));

    let large = batch
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("large integer literal should remain decimal");
    let negative = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("negative large integer literal should remain decimal");
    let fraction = batch
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("fractional literal should be decimal");
    assert_eq!(
        large.value(0),
        1_000_000_000_000_000_000_000_000_000_000_000
    );
    assert_eq!(
        negative.value(0),
        -1_000_000_000_000_000_000_000_000_000_000_000
    );
    assert_eq!(fraction.value(0), 125);
}
