use datafusion::arrow::array::{Array, Decimal128Array, Float32Array, Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn bround_uses_half_even_for_positive_and_negative_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                bround(CAST(2.5 AS DOUBLE)) AS even_positive, \
                bround(CAST(3.5 AS DOUBLE)) AS odd_positive, \
                bround(CAST(-2.5 AS DOUBLE)) AS even_negative, \
                bround(CAST(-3.5 AS DOUBLE)) AS odd_negative, \
                bround(CAST(2.5 AS FLOAT), 0) AS float_even, \
                bround(CAST(25 AS INT), -1) AS integer_even, \
                bround(CAST(-35 AS INT), -1) AS integer_odd",
        )
        .await
        .expect("bround should plan")
        .collect()
        .await
        .expect("bround should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    assert_eq!(batch.column(4).data_type(), &DataType::Float32);
    assert_eq!(batch.column(5).data_type(), &DataType::Int32);
    assert_eq!(batch.column(6).data_type(), &DataType::Int32);
    let doubles = batch
        .columns()
        .iter()
        .take(4)
        .map(|column| column.as_any().downcast_ref::<Float64Array>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        doubles
            .iter()
            .map(|array| array.value(0))
            .collect::<Vec<_>>(),
        [2.0, 4.0, -2.0, -4.0]
    );
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(0),
        2.0
    );
    let integers = batch
        .columns()
        .iter()
        .skip(5)
        .map(|column| column.as_any().downcast_ref::<Int32Array>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(integers[0].value(0), 20);
    assert_eq!(integers[1].value(0), -40);
}

#[tokio::test]
async fn bround_decimal_type_scale_and_nulls_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                bround(CAST(2.345 AS DECIMAL(5, 3)), 2) AS decimal_tie_down, \
                bround(CAST(-2.345 AS DECIMAL(5, 3)), 2) AS negative_decimal_tie_down, \
                bround(CAST(2.355 AS DECIMAL(5, 3)), 2) AS decimal_tie_up",
        )
        .await
        .expect("bround decimal/null cases should plan")
        .collect()
        .await
        .expect("bround decimal/null cases should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(batch.column(2).data_type(), &DataType::Decimal128(5, 2));
    let decimals = batch
        .columns()
        .iter()
        .take(3)
        .map(|column| column.as_any().downcast_ref::<Decimal128Array>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(decimals[0].value(0), 234);
    assert_eq!(decimals[1].value(0), -234);
    assert_eq!(decimals[2].value(0), 236);
}

#[tokio::test]
async fn bround_accepts_foldable_integer_scales_and_null_scale() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                bround(CAST(25 AS INT), 1) AS literal_scale, \
                bround(CAST(25 AS INT), CAST(1 AS INT)) AS casted_scale, \
                bround(CAST(25 AS INT), CAST(NULL AS INT)) AS null_scale, \
                bround(CAST(NULL AS INT), -1) AS null_input",
        )
        .await
        .expect("bround integer scale cases should plan")
        .collect()
        .await
        .expect("bround integer scale cases should execute");

    let batch = &batches[0];
    for column in [0, 1] {
        assert_eq!(batch.column(column).data_type(), &DataType::Int32);
        assert_eq!(
            batch
                .column(column)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            25
        );
    }
    assert!(batch.column(2).is_null(0));
    assert!(batch.column(3).is_null(0));
}
