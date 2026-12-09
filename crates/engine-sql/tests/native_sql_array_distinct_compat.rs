use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_distinct_keeps_first_values_and_one_null() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_distinct(array(CAST(1 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(NULL AS INT), CAST(2 AS INT))) AS numbers, \
                array_distinct(array('a', 'b', 'a')) AS strings, \
                array_distinct(CAST(NULL AS ARRAY<STRING>)) AS null_array",
        )
        .await
        .expect("array_distinct should plan")
        .collect()
        .await
        .expect("array_distinct should execute");

    let batch = &batches[0];
    let numbers = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_distinct returns ARRAY")
        .value(0);
    let numbers = numbers
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(numbers.len(), 3);
    assert_eq!(numbers.value(0), 1);
    assert!(numbers.is_null(1));
    assert_eq!(numbers.value(2), 2);

    let strings = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_distinct returns ARRAY")
        .value(0);
    let strings = strings
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING array");
    assert_eq!(strings.len(), 2);
    assert_eq!(strings.value(0), "a");
    assert_eq!(strings.value(1), "b");

    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_distinct returns ARRAY")
            .is_null(0)
    );
}
