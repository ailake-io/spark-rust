use datafusion::arrow::array::{Array, Int32Array, LargeListArray, ListArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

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

#[tokio::test]
async fn array_compact_preserves_large_list_type_and_null_arrays() {
    let item_field = Arc::new(Field::new("item", DataType::Int32, true));
    let values = Arc::new(Int32Array::from(vec![Some(1), None, Some(3), None]));
    let input = LargeListArray::try_new(
        Arc::clone(&item_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i64, 3, 3, 4])),
        values,
        Some(NullBuffer::from(vec![true, false, true])),
    )
    .expect("LargeListArray input should be valid");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "items",
        input.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(input)])
        .expect("LargeList batch should be valid");

    let session = NativeSession::new();
    session
        .register_batch("large_list_input", batch)
        .expect("register LargeList input");
    let batches = session
        .sql("SELECT array_compact(items) AS compacted FROM large_list_input")
        .await
        .expect("array_compact should plan for LargeList")
        .collect()
        .await
        .expect("array_compact should execute for LargeList");

    let batch = &batches[0];
    assert!(matches!(
        batch.column(0).data_type(),
        DataType::LargeList(_)
    ));
    let output = batch
        .column(0)
        .as_any()
        .downcast_ref::<LargeListArray>()
        .expect("array_compact should preserve LargeList");
    assert_eq!(output.value_length(0), 2);
    assert!(output.is_null(1));
    assert_eq!(output.value_length(2), 0);
    let values = output
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("LargeList values should remain INT");
    assert_eq!(values.values(), &[1, 3]);
}
