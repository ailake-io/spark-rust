use datafusion::arrow::array::{Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_compact_removes_only_outer_null_elements() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_compact(array(CAST(1 AS INT), NULL, CAST(3 AS INT))) AS ordinary, \
                array_compact(array(CAST(NULL AS INT), CAST(NULL AS INT))) AS all_null, \
                array_compact(CAST(NULL AS ARRAY<INT>)) AS null_array, \
                array_compact(array(array(CAST(1 AS INT), CAST(NULL AS INT)), CAST(NULL AS ARRAY<INT>), array(CAST(2 AS INT)))) AS nested",
        )
        .await
        .expect("array_compact should plan")
        .collect()
        .await
        .expect("array_compact should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::List(_)));
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array_compact returns ARRAY")
        })
        .collect::<Vec<_>>();

    let ordinary = values[0].value(0);
    assert_eq!(
        ordinary
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT array")
            .values(),
        &[1, 3]
    );
    assert_eq!(values[1].value_length(0), 0);
    assert!(values[2].is_null(0));
    let nested = values[3].value(0);
    let nested_values = nested
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("nested ARRAY values");
    assert_eq!(nested_values.len(), 2);
    assert_eq!(nested_values.value_length(0), 2);
    assert!(nested_values.value(0).is_null(1));
}
