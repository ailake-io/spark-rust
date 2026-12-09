use datafusion::arrow::array::{
    Array, BinaryArray, BinaryViewArray, BinaryViewBuilder, Int32Array, ListArray, StringArray,
    StringViewArray, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!("reverse should return STRING, got {:?}", array.data_type());
    }
}

#[tokio::test]
async fn reverse_matches_spark_for_utf8_arrays_nulls_and_binary() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                reverse('A🙂é') AS unicode, \
                reverse('éx') AS combining, \
                reverse(array(1, CAST(NULL AS INT), 3)) AS values, \
                reverse(CAST(array() AS ARRAY<INT>)) AS empty_values, \
                reverse(CAST(NULL AS ARRAY<INT>)) AS null_values, \
                reverse(CAST('éa' AS BINARY)) AS bytes",
        )
        .await
        .expect("reverse should plan")
        .collect()
        .await
        .expect("reverse should execute");

    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0).as_ref(), 0), Some("é🙂A"));
    // Spark reverses Unicode code points, not extended grapheme clusters.
    assert_eq!(string_value(batch.column(1).as_ref(), 0), Some("x́e"));

    let values = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("reverse array result should be ARRAY<INT>")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("reverse array elements should remain INT");
    assert_eq!(values.value(0), 3);
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 1);

    let empty = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("empty result should remain ARRAY<INT>");
    assert_eq!(empty.value_length(0), 0);
    assert!(batch.column(4).is_null(0));

    let bytes = batch
        .column(5)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("binary reverse should preserve BINARY type");
    assert_eq!(bytes.value(0), &[b'a', 0xa9, 0xc3]);
}

#[tokio::test]
async fn reverse_accepts_arrow_view_string_and_binary_arrays() {
    let mut text = StringViewBuilder::new();
    text.append_value("A🙂é");
    let mut binary = BinaryViewBuilder::new();
    binary.append_value([1_u8, 2, 3]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8View, false),
        Field::new("binary", DataType::BinaryView, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(text.finish()), Arc::new(binary.finish())],
    )
    .expect("view-typed batch should be valid");
    let session = NativeSession::new();
    session
        .register_batch("view_input", batch)
        .expect("register view-typed input");
    let batches = session
        .sql("SELECT reverse(text) AS reversed_text, reverse(binary) AS reversed_binary FROM view_input")
        .await
        .expect("reverse should plan for Arrow view types")
        .collect()
        .await
        .expect("reverse should execute for Arrow view types");
    let text = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("reverse should preserve Utf8View");
    let binary = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .expect("reverse should preserve BinaryView");
    assert_eq!(text.value(0), "é🙂A");
    assert_eq!(binary.value(0), &[3, 2, 1]);
}
