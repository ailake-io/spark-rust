use datafusion::arrow::array::{Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn flatten_matches_spark_nested_and_null_array_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                flatten(array(array(CAST(1 AS INT), CAST(2 AS INT)), array(CAST(3 AS INT), CAST(4 AS INT)))) AS ordinary, \
                flatten(array(array(CAST(1 AS INT)), CAST(NULL AS ARRAY<INT>), array(CAST(2 AS INT)))) AS null_inner, \
                flatten(CAST(NULL AS ARRAY<ARRAY<INT>>)) AS null_outer",
        )
        .await
        .expect("flatten SQL should plan")
        .collect()
        .await
        .expect("flatten SQL should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::List(_)));
    }
    let ordinary = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("flatten returns ARRAY");
    let ordinary_values = ordinary.value(0);
    let flattened = ordinary_values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("flatten returns INT elements");
    assert_eq!(flattened.values(), &[1, 2, 3, 4]);

    let null_inner = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("flatten returns ARRAY");
    assert!(null_inner.is_null(0));

    let null_outer = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("flatten returns ARRAY");
    assert!(null_outer.is_null(0));
}
