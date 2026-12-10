use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_join_matches_spark_null_replacement_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_join(array('hello', NULL, 'world'), ' ') AS skipped, \
                array_join(array('hello', NULL, 'world'), ' ', ',') AS replaced, \
                array_join(array('hello', NULL, 'world'), ' ', CAST(NULL AS STRING)) AS null_replacement, \
                array_join(CAST(NULL AS ARRAY<STRING>), ',') AS null_array, \
                array_join(array('hello'), CAST(NULL AS STRING)) AS null_delimiter, \
                array_join(CAST(array() AS ARRAY<STRING>), ',') AS empty_array, \
                array_join(array(1, CAST(NULL AS INT), 2), ',', 'null') AS numeric_elements, \
                array_join(array(CAST(NULL AS STRING), 'a', CAST(NULL AS STRING)), ',', '-') AS replacement_boundaries",
        )
        .await
        .expect("array_join should plan")
        .collect()
        .await
        .expect("array_join should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("array_join returns STRING")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), "hello world");
    assert_eq!(values[1].value(0), "hello , world");
    assert!(values[2].is_null(0));
    assert!(values[3].is_null(0));
    assert!(values[4].is_null(0));
    assert_eq!(values[5].value(0), "");
    assert_eq!(values[6].value(0), "1,null,2");
    assert_eq!(values[7].value(0), "-,a,-");
}
