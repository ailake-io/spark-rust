use datafusion::arrow::array::{Array, Int32Array, ListArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn transform_matches_spark_lambda_values_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                transform(array(CAST(1 AS INT), CAST(NULL AS INT), CAST(3 AS INT)), x -> x + CAST(10 AS INT)) AS shifted, \
                transform(array(CAST(4 AS INT), CAST(5 AS INT)), (x, i) -> x + i) AS indexed, \
                transform(CAST(NULL AS ARRAY<INT>), x -> x + 1) AS null_array, \
                transform(CAST(array() AS ARRAY<INT>), x -> x + 1) AS empty_array",
        )
        .await
        .expect("transform should plan")
        .collect()
        .await
        .expect("transform should execute");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<ListArray>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        arrays[0].values().data_type(),
        &datafusion::arrow::datatypes::DataType::Int32
    );
    let shifted = arrays[0]
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(shifted.value(0), 11);
    assert!(shifted.is_null(1));
    assert_eq!(shifted.value(2), 13);
    let indexed = arrays[1]
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(indexed.values(), &[4, 6]);
    assert!(arrays[2].is_null(0));
    assert_eq!(arrays[3].value_length(0), 0);
}
