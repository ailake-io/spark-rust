use datafusion::arrow::array::{Array, Int32Array, ListArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_repeat_matches_spark_count_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_repeat(CAST(7 AS INT), 3) AS repeated, \
                array_repeat(CAST(7 AS INT), 0) AS zero_count, \
                array_repeat(CAST(7 AS INT), -2) AS negative_count, \
                array_repeat(CAST(7 AS INT), CAST(2 AS BIGINT)) AS widened_count, \
                array_repeat(CAST(NULL AS INT), 2) AS null_element, \
                array_repeat(CAST(7 AS INT), CAST(NULL AS INT)) AS null_count",
        )
        .await
        .expect("array_repeat should plan")
        .collect()
        .await
        .expect("array_repeat should execute");

    let batch = &batches[0];
    let lists = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array_repeat should return an array")
        })
        .collect::<Vec<_>>();

    let repeated = lists[0];
    assert_eq!(repeated.value_length(0), 3);
    let repeated_values = repeated
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(repeated_values.values(), &[7, 7, 7]);
    assert_eq!(lists[1].value_length(0), 0);
    assert_eq!(lists[2].value_length(0), 0);
    assert_eq!(lists[3].value_length(0), 2);
    let widened_values = lists[3]
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(widened_values.values(), &[7, 7]);
    assert_eq!(lists[4].value_length(0), 2);
    assert!(lists[4].values().is_null(0));
    assert!(lists[4].values().is_null(1));
    assert!(lists[5].is_null(0));
}
