use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_position_matches_spark_position_null_and_numeric_coercion_rules() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_position(array(312, 773, 708, 708), 708) AS first_match, \
                array_position(array(312, 773, 708, 708), 414) AS missing, \
                array_position(array(1, NULL, 3), 3) AS skips_null_element, \
                array_position(array(1, 2), CAST(2 AS BIGINT)) AS coerced_match, \
                array_position(array(1, NULL), CAST(NULL AS INT)) AS null_element, \
                array_position(CAST(NULL AS ARRAY<INT>), 1) AS null_array",
        )
        .await
        .expect("array_position should plan")
        .collect()
        .await
        .expect("array_position should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int64);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("array_position returns LONG")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 3);
    assert_eq!(values[1].value(0), 0);
    assert_eq!(values[2].value(0), 3);
    assert_eq!(values[3].value(0), 2);
    assert!(values[4].is_null(0));
    assert!(values[5].is_null(0));
}

#[tokio::test]
async fn array_position_matches_spark_nan_equality() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_position(\
                array(CAST('NaN' AS DOUBLE), 1.0, CAST('NaN' AS DOUBLE)), \
                CAST('NaN' AS DOUBLE)) AS position",
        )
        .await
        .expect("array_position with NaN should plan")
        .collect()
        .await
        .expect("array_position with NaN should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("array_position returns LONG");
    assert_eq!(result.value(0), 1);
}

#[tokio::test]
async fn array_position_handles_empty_all_null_and_null_search_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_position(CAST(array() AS ARRAY<INT>), 1) AS empty_array, \
                array_position(array(CAST(NULL AS INT)), 1) AS all_null_missing, \
                array_position(array(CAST(NULL AS INT)), CAST(NULL AS INT)) AS null_search, \
                array_position(array(CAST('NaN' AS DOUBLE), 1.0), 1.0) AS after_nan",
        )
        .await
        .expect("array_position edge cases should plan")
        .collect()
        .await
        .expect("array_position edge cases should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("array_position returns LONG")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 0);
    assert_eq!(values[1].value(0), 0);
    assert!(values[2].is_null(0));
    assert_eq!(values[3].value(0), 2);
}

#[tokio::test]
async fn array_position_sql_rejects_untyped_null_as_array_argument() {
    let result = match NativeSession::new()
        .sql("SELECT array_position(NULL, 1)")
        .await
    {
        Ok(frame) => frame.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };

    assert!(
        result.is_err(),
        "Spark requires an ARRAY as argument one; got {result:?}"
    );
}

#[tokio::test]
async fn spark_array_position_alias_rejects_untyped_null_as_array_argument() {
    let result = match NativeSession::new()
        .sql("SELECT spark_array_position(NULL, 1)")
        .await
    {
        Ok(frame) => frame.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };

    assert!(
        result.is_err(),
        "the native UDF must reject NULL as argument one; got {result:?}"
    );
}

#[tokio::test]
async fn array_position_compares_nested_struct_elements() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_position( \
                array( \
                    named_struct('id', 1, 'label', 'first'), \
                    named_struct('id', 2, 'label', CAST(NULL AS STRING)) \
                ), \
                named_struct('id', 2, 'label', CAST(NULL AS STRING)) \
             ) AS position",
        )
        .await
        .expect("array_position over STRUCT values should plan")
        .collect()
        .await
        .expect("array_position over STRUCT values should execute");

    let position = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("array_position returns LONG");
    assert_eq!(position.value(0), 2);
}
