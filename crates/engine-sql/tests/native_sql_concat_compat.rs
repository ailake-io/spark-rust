use datafusion::arrow::array::{Array, BinaryArray, Int32Array, ListArray, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn concat_handles_spark_string_binary_array_and_null_inputs() {
    let batches = NativeSession::new()
        .sql(
            "SELECT concat('value=', 1, 2.5) AS text_value, \
                    concat(CAST('ab' AS BINARY), CAST('cd' AS BINARY)) AS binary_value, \
                    concat(array(CAST(1 AS INT), CAST(NULL AS INT)), array(2, 3)) AS array_value, \
                    concat(CAST(NULL AS STRING), 'x') AS null_value, \
                    concat(array(1), CAST(NULL AS ARRAY<INT>)) AS null_array, \
                    concat(NULL, array(4)) AS null_first_array, \
                    concat(CAST(NULL AS BINARY), CAST('z' AS BINARY)) AS null_binary, \
                    concat() AS empty_concat",
        )
        .await
        .expect("Spark concat input families should plan")
        .collect()
        .await
        .expect("Spark concat inputs should execute");

    let batch = &batches[0];
    let text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("mixed numeric/string concat should return STRING");
    assert_eq!(text.value(0), "value=12.5");

    let binary = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("binary concat should return BINARY");
    assert_eq!(binary.value(0), b"abcd");

    let array = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap_or_else(|| {
            panic!(
                "array concat should return ARRAY, got {}",
                batch.column(2).data_type()
            )
        });
    let items = array.value(0);
    let items = items
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array concat should preserve INT elements");
    assert_eq!(items.len(), 4);
    assert_eq!(items.value(0), 1);
    assert!(items.is_null(1));
    assert_eq!(items.value(2), 2);
    assert_eq!(items.value(3), 3);

    assert!(batch.column(3).is_null(0));
    assert!(batch.column(4).is_null(0));
    assert!(batch.column(5).is_null(0));
    assert!(matches!(
        batch.column(5).data_type(),
        datafusion::arrow::datatypes::DataType::List(_)
    ));
    assert!(batch.column(6).is_null(0));
    assert_eq!(
        batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        ""
    );
    assert!(matches!(
        batch.column(0).data_type(),
        datafusion::arrow::datatypes::DataType::Utf8
    ));
    assert!(matches!(
        batch.column(1).data_type(),
        datafusion::arrow::datatypes::DataType::Binary
    ));
    assert!(matches!(
        batch.column(2).data_type(),
        datafusion::arrow::datatypes::DataType::List(_)
    ));
}
