use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn locate_and_position_match_spark_search_positions() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                locate('na', 'banana') AS locate_first, \
                locate('ana', 'banana', 4) AS locate_from_position, \
                position('a', 'banana') AS position_first, \
                position('a', 'banana', 3) AS position_from_start, \
                locate('😀', 'a😀b') AS locate_unicode, \
                position('x', 'abc') AS not_found, \
                locate('a', 'abc', 0) AS invalid_start, \
                locate('a', 'abc', CAST(NULL AS INT)) AS null_start, \
                locate('', 'abc') AS empty_needle, \
                locate(CAST(NULL AS STRING), 'abc') AS null_needle, \
                position('a', CAST(NULL AS STRING)) AS null_input",
        )
        .await
        .expect("locate/position query should plan")
        .collect()
        .await
        .expect("locate/position query should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let expected = [
        Some(3),
        Some(4),
        Some(2),
        Some(4),
        Some(2),
        Some(0),
        Some(0),
        Some(0),
        Some(1),
        None,
        None,
    ];
    for (index, expected) in expected.into_iter().enumerate() {
        let values = batch
            .column(index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Spark locate/position should return INT");
        assert_eq!(values.len(), 1);
        match expected {
            Some(expected) => assert_eq!(values.value(0), expected),
            None => assert!(values.is_null(0)),
        }
    }
}
