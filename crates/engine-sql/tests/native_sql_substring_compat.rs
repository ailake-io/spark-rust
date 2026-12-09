use datafusion::arrow::array::{
    Array, BinaryArray, BinaryViewArray, BinaryViewBuilder, LargeBinaryArray, LargeBinaryBuilder,
    LargeStringArray, StringArray, StringViewArray, StringViewBuilder,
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
        panic!(
            "substring should return STRING, got {:?}",
            array.data_type()
        );
    }
}

#[tokio::test]
async fn substring_preserves_view_and_large_arrow_string_binary_types() {
    let mut view_text = StringViewBuilder::new();
    view_text.append_value("A🙂éZ");
    let large_text = LargeStringArray::from(vec!["A🙂éZ"]);
    let mut view_bytes = BinaryViewBuilder::new();
    view_bytes.append_value([0x61_u8, 0xf0, 0x9f, 0x99, 0x82, 0x7a]);
    let mut large_bytes = LargeBinaryBuilder::new();
    large_bytes.append_value([0x61_u8, 0xf0, 0x9f, 0x99, 0x82, 0x7a]);

    let schema = Arc::new(Schema::new(vec![
        Field::new("view_text", DataType::Utf8View, false),
        Field::new("large_text", DataType::LargeUtf8, false),
        Field::new("view_bytes", DataType::BinaryView, false),
        Field::new("large_bytes", DataType::LargeBinary, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(view_text.finish()),
            Arc::new(large_text),
            Arc::new(view_bytes.finish()),
            Arc::new(large_bytes.finish()),
        ],
    )
    .expect("view and large arrays should form a batch");
    let session = NativeSession::new();
    session
        .register_batch("substring_types", batch)
        .expect("register view and large arrays");
    let batches = session
        .sql(
            "SELECT substring(view_text, 2, 3), substring(large_text, 2, 3), \
                    substring(view_bytes, -3, 2), substring(large_bytes, -3, 2) \
             FROM substring_types",
        )
        .await
        .expect("substring should plan for view and large types")
        .collect()
        .await
        .expect("substring should execute for view and large types");
    let batch = &batches[0];

    let view_text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("substring should preserve Utf8View");
    let large_text = batch
        .column(1)
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .expect("substring should preserve LargeUtf8");
    let view_bytes = batch
        .column(2)
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .expect("substring should preserve BinaryView");
    let large_bytes = batch
        .column(3)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .expect("substring should preserve LargeBinary");
    assert_eq!(view_text.value(0), "🙂é");
    assert_eq!(large_text.value(0), "🙂é");
    assert_eq!(view_bytes.value(0), &[0x99, 0x82]);
    assert_eq!(large_bytes.value(0), &[0x99, 0x82]);
}

#[tokio::test]
async fn substring_and_substr_cover_unicode_positions_and_sql_syntax() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                substring('A🙂éZ', 2, 3) AS unicode_slice, \
                substr('A🙂éZ', 2) AS omitted_length, \
                substring('A🙂éZ', 0, 2) AS zero_position, \
                substring('A🙂éZ', -3, 3) AS negative_position, \
                substring('abcdef', 3, -2) AS negative_length, \
                substring('A🙂éZ' FROM 2 FOR 3) AS from_for_syntax, \
                substr('A🙂éZ' FROM 2) AS from_syntax, \
                substring(encode('a🙂z', 'UTF-8'), -3, 2) AS binary_slice, \
                substring(encode('a🙂z', 'UTF-8'), 0, 2) AS binary_zero, \
                substring('abc', 12, 3) AS start_past_end, \
                substring(CAST(NULL AS STRING), 1, 2) AS null_input, \
                substr('abc', CAST(NULL AS INT), 2) AS null_position, \
                substring('abc', 1, CAST(NULL AS INT)) AS null_length, \
                substring('abcdef', CAST(2 AS BIGINT), CAST(2 AS BIGINT)) AS bigint_position",
        )
        .await
        .expect("substring SQL should plan")
        .collect()
        .await
        .expect("substring SQL should execute");

    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0).as_ref(), 0), Some("🙂é"));
    assert_eq!(string_value(batch.column(1).as_ref(), 0), Some("🙂éZ"));
    assert_eq!(string_value(batch.column(2).as_ref(), 0), Some("A🙂"));
    assert_eq!(string_value(batch.column(3).as_ref(), 0), Some("éZ"));
    assert_eq!(string_value(batch.column(4).as_ref(), 0), Some(""));
    assert_eq!(string_value(batch.column(5).as_ref(), 0), Some("🙂é"));
    assert_eq!(string_value(batch.column(6).as_ref(), 0), Some("🙂éZ"));
    let binary = batch
        .column(7)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("substring should preserve BINARY type");
    assert_eq!(binary.value(0), &[0x99, 0x82]);
    let binary_zero = batch
        .column(8)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("substring should preserve BINARY type for position zero");
    assert_eq!(binary_zero.value(0), &[b'a', 0xf0]);
    assert_eq!(string_value(batch.column(9).as_ref(), 0), Some(""));
    assert!(batch.column(10).is_null(0));
    assert!(batch.column(11).is_null(0));
    assert!(batch.column(12).is_null(0));
    assert_eq!(string_value(batch.column(13).as_ref(), 0), Some("bc"));
}
