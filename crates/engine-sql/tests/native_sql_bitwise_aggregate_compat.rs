use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use engine_sql::NativeSession;

fn signed_integer_value(value: ScalarValue) -> i64 {
    match value {
        ScalarValue::Int8(Some(value)) => i64::from(value),
        ScalarValue::Int16(Some(value)) => i64::from(value),
        ScalarValue::Int32(Some(value)) => i64::from(value),
        ScalarValue::Int64(Some(value)) => value,
        other => panic!("expected non-null signed integer, got {other:?}"),
    }
}

#[tokio::test]
async fn bitwise_aggregates_preserve_integral_types_and_compute_expected_bits() {
    let session = NativeSession::new();
    for (type_name, expected_type) in [
        ("TINYINT", DataType::Int8),
        ("SMALLINT", DataType::Int16),
        ("INT", DataType::Int32),
        ("BIGINT", DataType::Int64),
    ] {
        let query = format!(
            "SELECT \
               bit_and(CAST(value AS {type_name})) AS and_value, \
               bit_or(CAST(value AS {type_name})) AS or_value, \
               bit_xor(CAST(value AS {type_name})) AS xor_value \
             FROM VALUES (3), (5) AS input(value)"
        );
        let batches = session
            .sql(&query)
            .await
            .expect("bitwise aggregate query should plan")
            .collect()
            .await
            .expect("bitwise aggregate query should execute");
        let batch = &batches[0];
        for field in batch.schema().fields() {
            assert_eq!(
                field.data_type(),
                &expected_type,
                "unexpected type for {type_name}"
            );
        }
        let values = (0..3)
            .map(|index| {
                signed_integer_value(
                    ScalarValue::try_from_array(batch.column(index).as_ref(), 0)
                        .expect("aggregate result should be readable"),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![1, 7, 6], "unexpected result for {type_name}");
    }
}

#[tokio::test]
async fn bitwise_aggregates_ignore_nulls_and_return_null_for_all_null_or_empty_input() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT bit_and(value) AS and_value, bit_or(value) AS or_value, bit_xor(value) AS xor_value \
             FROM VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS input(value)",
        )
        .await
        .expect("all-null aggregate query should plan")
        .collect()
        .await
        .expect("all-null aggregate query should execute");
    for column in &batches[0].columns()[..3] {
        assert!(column.is_null(0), "all-null input should produce NULL");
    }

    let batches = session
        .sql(
            "SELECT bit_and(value) AS and_value, bit_or(value) AS or_value, bit_xor(value) AS xor_value \
             FROM (SELECT CAST(1 AS INT) AS value WHERE FALSE) empty_input",
        )
        .await
        .expect("empty aggregate query should plan")
        .collect()
        .await
        .expect("empty aggregate query should execute");
    assert_eq!(batches[0].num_rows(), 1);
    for column in &batches[0].columns()[..3] {
        assert!(column.is_null(0), "empty input should produce NULL");
    }

    let batches = session
        .sql(
            "SELECT bit_and(value) AS and_value, bit_or(value) AS or_value, bit_xor(value) AS xor_value \
             FROM VALUES (3), (CAST(NULL AS INT)), (5) AS input(value)",
        )
        .await
        .expect("mixed-null aggregate query should plan")
        .collect()
        .await
        .expect("mixed-null aggregate query should execute");
    let and_value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let or_value = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let xor_value = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(and_value.values(), &[1]);
    assert_eq!(or_value.values(), &[7]);
    assert_eq!(xor_value.values(), &[6]);
}

#[tokio::test]
async fn bitwise_aggregates_support_group_by_filter_and_distinct() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT grp, \
               bit_and(DISTINCT value) FILTER (WHERE include_value) AS and_value, \
               bit_or(DISTINCT value) FILTER (WHERE include_value) AS or_value, \
               bit_xor(DISTINCT value) FILTER (WHERE include_value) AS xor_value \
             FROM VALUES \
               ('a', 3, TRUE), ('a', 3, TRUE), ('a', 5, TRUE), ('a', 7, FALSE), \
               ('b', 7, TRUE), ('b', CAST(NULL AS INT), TRUE) \
             AS input(grp, value, include_value) \
             GROUP BY grp ORDER BY grp",
        )
        .await
        .expect("grouped bitwise aggregate query should plan")
        .collect()
        .await
        .expect("grouped bitwise aggregate query should execute");

    let batch = &batches[0];
    let groups = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("group key should be STRING");
    assert_eq!(
        groups.iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("b")]
    );

    let and_values = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let or_values = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let xor_values = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(and_values.values(), &[1, 7]);
    assert_eq!(or_values.values(), &[7, 7]);
    assert_eq!(xor_values.values(), &[6, 7]);
}

#[tokio::test]
async fn bitwise_aggregates_preserve_signed_high_bits() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT bit_and(value) AS and_value, bit_or(value) AS or_value, bit_xor(value) AS xor_value \
             FROM VALUES (CAST(-1 AS BIGINT)), (CAST(-9223372036854775808 AS BIGINT)) AS input(value)",
        )
        .await
        .expect("negative bitwise aggregate query should plan")
        .collect()
        .await
        .expect("negative bitwise aggregate query should execute");
    let and_value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let or_value = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let xor_value = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(and_value.values(), &[i64::MIN]);
    assert_eq!(or_value.values(), &[-1]);
    assert_eq!(xor_value.values(), &[i64::MAX]);
}
