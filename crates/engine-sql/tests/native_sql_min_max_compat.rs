use datafusion::arrow::array::{Array, Decimal128Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn min_max_preserve_types_and_skip_nulls_like_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT min(i) AS min_int, max(i) AS max_int, \
                    min(s) AS min_string, max(s) AS max_string, \
                    min(d) AS min_decimal, max(d) AS max_decimal, \
                    min(n) AS null_only_min \
             FROM VALUES \
                (3, 'beta', CAST(1.20 AS DECIMAL(5, 2)), CAST(NULL AS INT)), \
                (CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS DECIMAL(5, 2)), CAST(NULL AS INT)), \
                (-1, 'alpha', CAST(3.40 AS DECIMAL(5, 2)), CAST(NULL AS INT)) \
             AS t(i, s, d, n)",
        )
        .await
        .expect("min/max should plan")
        .collect()
        .await
        .expect("min/max should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert!(matches!(
        batch.column(2).data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ));
    assert_eq!(batch.column(2).data_type(), batch.column(3).data_type());
    assert_eq!(batch.column(4).data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(batch.column(5).data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("min(INT) preserves INT")
            .value(0),
        -1
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("max(INT) preserves INT")
            .value(0),
        3
    );
    let min_string = datafusion::arrow::compute::cast(batch.column(2), &DataType::Utf8).unwrap();
    let max_string = datafusion::arrow::compute::cast(batch.column(3), &DataType::Utf8).unwrap();
    assert_eq!(
        min_string
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "alpha"
    );
    assert_eq!(
        max_string
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "beta"
    );
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("min(DECIMAL) preserves DECIMAL")
            .value(0),
        120
    );
    assert_eq!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("max(DECIMAL) preserves DECIMAL")
            .value(0),
        340
    );
    assert!(batch.column(6).is_null(0));
}

#[tokio::test]
async fn min_max_return_null_for_empty_global_input() {
    let batches = NativeSession::new()
        .sql(
            "SELECT min(value) AS smallest, max(value) AS largest \
             FROM VALUES (1) AS t(value) WHERE false",
        )
        .await
        .expect("empty min/max should plan")
        .collect()
        .await
        .expect("empty min/max should execute");

    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));
}
