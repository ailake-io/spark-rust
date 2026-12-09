use datafusion::arrow::array::{Array, FixedSizeListArray, Int32Array, LargeListArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

#[tokio::test]
async fn cardinality_and_size_count_large_list_elements() {
    let item_field = Arc::new(Field::new("item", DataType::Int32, true));
    let values = Arc::new(Int32Array::from(vec![None, Some(7)]));
    let large_list = LargeListArray::try_new(
        Arc::clone(&item_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i64, 0, 0, 2])),
        values,
        Some(NullBuffer::from(vec![true, false, true])),
    )
    .expect("LargeListArray input should be valid");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "items",
        large_list.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(large_list)])
        .expect("LargeList batch should be valid");

    let session = NativeSession::new();
    session
        .register_batch("large_list_input", batch)
        .expect("register LargeList input");
    let batches = session
        .sql("SELECT cardinality(items) AS cardinality, size(items) AS size FROM large_list_input")
        .await
        .expect("cardinality/size should plan for LargeList")
        .collect()
        .await
        .expect("cardinality/size should execute for LargeList");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
        let result = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("cardinality/size should return Spark INT");
        assert_eq!(result.value(0), 0, "empty arrays have size zero");
        assert!(result.is_null(1), "a NULL array returns NULL in ANSI mode");
        assert_eq!(result.value(2), 2, "NULL elements still count toward size");
    }
}

#[tokio::test]
async fn cardinality_and_size_count_fixed_size_list_elements() {
    let item_field = Arc::new(Field::new("item", DataType::Int32, true));
    let values = Arc::new(Int32Array::from(vec![
        None,
        Some(5),
        Some(100),
        Some(1),
        Some(2),
        Some(3),
    ]));
    let fixed_size_list = FixedSizeListArray::try_new(
        Arc::clone(&item_field),
        2,
        values,
        Some(NullBuffer::from(vec![true, false, true])),
    )
    .expect("FixedSizeListArray input should be valid");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "items",
        fixed_size_list.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(fixed_size_list)])
        .expect("FixedSizeList batch should be valid");

    let session = NativeSession::new();
    session
        .register_batch("fixed_size_list_input", batch)
        .expect("register FixedSizeList input");
    let batches = session
        .sql(
            "SELECT cardinality(items) AS cardinality, size(items) AS size \
             FROM fixed_size_list_input",
        )
        .await
        .expect("cardinality/size should plan for FixedSizeList")
        .collect()
        .await
        .expect("cardinality/size should execute for FixedSizeList");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
        let result = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("cardinality/size should return Spark INT");
        assert_eq!(result.value(0), 2, "array width is its cardinality");
        assert!(result.is_null(1), "a NULL array returns NULL in ANSI mode");
        assert_eq!(result.value(2), 2);
    }
}
