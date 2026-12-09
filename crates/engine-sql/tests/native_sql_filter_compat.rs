use datafusion::arrow::array::{Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_filter_matches_spark_lambda_index_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                filter(array(0, 2, 3), x -> x > 1) AS values_gt_one, \
                filter(array(0, 2, 3), (x, i) -> x > i) AS values_gt_index, \
                filter(array(0, CAST(NULL AS INT), 2, 3, CAST(NULL AS INT)), x -> x IS NOT NULL) AS non_null, \
                filter(array(0, CAST(NULL AS INT), 2), x -> x > 1) AS null_predicate_is_excluded, \
                filter(CAST(NULL AS ARRAY<INT>), x -> x > 1) AS null_array, \
                filter(CAST(array() AS ARRAY<INT>), x -> x > 1) AS empty_array",
        )
        .await
        .expect("filter should plan")
        .collect()
        .await
        .expect("filter should execute");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            let DataType::List(field) = column.data_type() else {
                panic!("filter should return LIST, got {}", column.data_type());
            };
            assert_eq!(field.data_type(), &DataType::Int32);
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("filter should return an array")
        })
        .collect::<Vec<_>>();

    let values = |index: usize| {
        arrays[index]
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("filter preserves INT element type")
    };
    assert_eq!(arrays[0].value_length(0), 2);
    assert_eq!(&values(0).values()[..], &[2, 3]);
    assert_eq!(arrays[1].value_length(0), 2);
    assert_eq!(&values(1).values()[..], &[2, 3]);
    assert_eq!(arrays[2].value_length(0), 3);
    assert_eq!(&values(2).values()[..], &[0, 2, 3]);
    assert_eq!(arrays[3].value_length(0), 1);
    assert_eq!(values(3).value(0), 2);
    assert!(arrays[4].is_null(0));
    assert_eq!(arrays[5].value_length(0), 0);
}
