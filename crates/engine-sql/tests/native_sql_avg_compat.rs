use datafusion::arrow::array::{Array, Decimal128Array, Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use engine_sql::NativeSession;

fn string_at(column: &dyn Array, row: usize) -> String {
    match ScalarValue::try_from_array(column, row).expect("read string scalar") {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value,
        value => panic!("expected string, received {value:?}"),
    }
}

#[tokio::test]
async fn avg_decimal_grouped_matches_spark_result_type_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT grp, avg(int_value) AS avg_int, avg(decimal_value) AS avg_decimal, \
                    mean(decimal_value) AS mean_decimal \
             FROM VALUES \
                (CAST(1 AS INT), CAST(2 AS INT), CAST(1.20 AS DECIMAL(5, 2))), \
                (CAST(1 AS INT), CAST(4 AS INT), CAST(2.30 AS DECIMAL(5, 2))), \
                (CAST(1 AS INT), CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2))), \
                (CAST(2 AS INT), CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2))), \
                (CAST(2 AS INT), CAST(6 AS INT), CAST(NULL AS DECIMAL(5, 2))), \
                (CAST(3 AS INT), CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2))) \
             AS t(grp, int_value, decimal_value) \
             GROUP BY grp ORDER BY grp",
        )
        .await
        .expect("grouped avg SQL should plan")
        .collect()
        .await
        .expect("grouped avg SQL should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Float64);
    assert_eq!(batch.column(2).data_type(), &DataType::Decimal128(9, 6));
    assert_eq!(batch.column(3).data_type(), &DataType::Decimal128(9, 6));
    let groups = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("group key should be INT");
    let int_averages = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("avg(INT) returns DOUBLE");
    let decimal_averages = batch
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("avg(DECIMAL(5, 2)) returns DECIMAL(9, 6)");
    let decimal_means = batch
        .column(3)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("mean(DECIMAL(5, 2)) returns DECIMAL(9, 6)");
    assert_eq!(groups.values(), &[1, 2, 3]);
    assert_eq!(int_averages.value(0), 3.0);
    assert_eq!(decimal_averages.value(0), 1_750_000);
    assert_eq!(decimal_means.value(0), 1_750_000);
    assert_eq!(int_averages.value(1), 6.0);
    assert!(decimal_averages.is_null(1));
    assert!(decimal_means.is_null(1));
    assert!(int_averages.is_null(2));
    assert!(decimal_averages.is_null(2));
    assert!(decimal_means.is_null(2));
}

#[tokio::test]
async fn try_avg_preserves_spark_types_and_returns_null_on_decimal_overflow() {
    let ordinary = NativeSession::new()
        .sql(
            "SELECT try_avg(int_value) AS avg_int, \
                    try_avg(decimal_value) AS avg_decimal, \
                    try_avg(CAST(NULL AS INT)) AS avg_null \
             FROM VALUES \
                (CAST(2 AS INT), CAST(1.20 AS DECIMAL(5, 2))), \
                (CAST(4 AS INT), CAST(2.30 AS DECIMAL(5, 2))) \
             AS t(int_value, decimal_value)",
        )
        .await
        .expect("try_avg should plan")
        .collect()
        .await
        .expect("try_avg should execute");
    let batch = &ordinary[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(9, 6));
    assert_eq!(batch.column(2).data_type(), &DataType::Float64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        3.0
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        1_750_000
    );
    assert!(batch.column(2).is_null(0));

    let overflow = NativeSession::new()
        .sql(
            "SELECT try_avg(value) AS average FROM VALUES \
                (CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))), \
                (CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))) \
             AS t(value)",
        )
        .await
        .expect("overflowing try_avg should plan")
        .collect()
        .await
        .expect("try_avg should convert decimal overflow to NULL");
    assert_eq!(
        overflow[0].column(0).data_type(),
        &DataType::Decimal128(38, 4)
    );
    assert!(overflow[0].column(0).is_null(0));
}

#[tokio::test]
async fn try_avg_interval_sum_overflow_returns_null() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(c0), CAST(c0 AS STRING) FROM ( \
                SELECT try_avg(col) AS c0 FROM VALUES \
                    (INTERVAL '2147483647 months'), (INTERVAL '1 months') AS tab(col) \
            ) AS t",
        )
        .await
        .expect("interval try_avg should plan")
        .collect()
        .await
        .expect("interval try_avg overflow should produce NULL");

    let batch = &batches[0];
    assert_eq!(string_at(batch.column(0), 0), "interval year to month");
    assert!(batch.column(1).is_null(0));
}

#[tokio::test]
async fn avg_caps_decimal_output_precision_at_spark_limit() {
    let batches = NativeSession::new()
        .sql(
            "SELECT avg(value) AS average FROM VALUES \
                (CAST('1000000000000000000000000000000000' AS DECIMAL(38, 0))) \
             AS t(value)",
        )
        .await
        .expect("avg decimal(38, 0) should plan")
        .collect()
        .await
        .expect("average value fits Spark's decimal(38, 4) output");

    assert_eq!(
        batches[0].column(0).data_type(),
        &DataType::Decimal128(38, 4)
    );
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("avg(DECIMAL(38, 0)) returns DECIMAL(38, 4)")
            .value(0),
        10_000_000_000_000_000_000_000_000_000_000_000_000
    );
}
