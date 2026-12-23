use datafusion::arrow::array::{Array, Int64Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::collections::HashSet;
use std::sync::Arc;

#[tokio::test]
async fn collect_aggregates_skip_nulls_and_merge_input_batches() {
    let session = NativeSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let first = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(1)]))],
    )
    .expect("first input batch");
    let second = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![Some(2), Some(1)]))],
    )
    .expect("second input batch");
    session
        .register_batches("input", schema, vec![vec![first, second]])
        .expect("register two input batches");

    let batches = session
        .sql("SELECT collect_list(value) AS listed, collect_set(value) AS unique_values FROM input")
        .await
        .expect("collect query should plan")
        .collect()
        .await
        .expect("collect query should execute");
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let listed = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_list output");
    let listed_array = listed.value(0);
    let listed_values = listed_array
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("collect_list values");
    assert_eq!(listed_values.values(), &[1, 1, 2, 1]);

    let unique = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_set output");
    let unique_array = unique.value(0);
    let unique_values = unique_array
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("collect_set values");
    let unique_values = unique_values
        .values()
        .iter()
        .copied()
        .collect::<HashSet<_>>();
    assert_eq!(unique_values, HashSet::from([1, 2]));
}

#[tokio::test]
async fn collect_aggregates_return_empty_arrays_for_no_non_null_values() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT collect_list(value) AS listed, collect_set(value) AS unique_values FROM (SELECT CAST(NULL AS INT) AS value) input")
        .await
        .expect("empty collect query should plan")
        .collect()
        .await
        .expect("empty collect query should execute");
    let batch = &batches[0];
    for column in batch.columns() {
        let values = column
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("collect output should be list");
        assert_eq!(values.len(), 1);
        assert!(!values.is_null(0));
        assert_eq!(values.value(0).len(), 0);
    }
}

#[tokio::test]
async fn collect_set_deduplicates_nested_array_values() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT collect_set(value) FROM (VALUES (array(1, 2)), (array(1, 2)), (array(2, 1))) AS input(value)")
        .await
        .expect("nested collect_set query should plan")
        .collect()
        .await
        .expect("nested collect_set query should execute");
    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_set output");
    assert_eq!(result.value(0).len(), 2);
}

#[tokio::test]
async fn grouped_collect_keeps_order_returns_empty_lists_and_has_no_item_cap() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT k, collect_list(v) AS l, collect_set(v) AS s FROM VALUES \
             (1, NULL), (2, 4), (2, 3), (2, 4), (3, 5) AS t(k, v) \
             GROUP BY k ORDER BY k",
        )
        .await
        .expect("grouped collect should plan")
        .collect()
        .await
        .expect("grouped collect should execute");
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format")
        .to_string();
    assert!(text.contains("| 1 | []        | []     |"), "{text}");
    assert!(text.contains("| 2 | [4, 3, 4] | [4, 3] |"), "{text}");

    // Spark has no 1M item cap on one collected array.
    let batches = session
        .sql("SELECT size(collect_list(id)), size(collect_set(id)) FROM range(1500000)")
        .await
        .expect("large collect should plan")
        .collect()
        .await
        .expect("large collect should execute");
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format")
        .to_string();
    assert_eq!(text.matches("1500000").count(), 2, "{text}");
}
