use datafusion::arrow::array::{
    Array, BinaryViewBuilder, Int32Array, LargeBinaryBuilder, LargeStringArray, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

fn int_values(array: &dyn Array) -> Vec<Option<i32>> {
    let values = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("byte length functions should return Spark INT");
    (0..values.len())
        .map(|row| (!values.is_null(row)).then(|| values.value(row)))
        .collect()
}

#[tokio::test]
async fn bit_and_octet_length_count_utf8_bytes_and_binary_bytes() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                bit_length('café') AS string_bits, \
                octet_length('café ') AS string_bytes, \
                bit_length(x'c3a900') AS binary_bits, \
                octet_length(x'c3a900') AS binary_bytes, \
                bit_length('') AS empty_string_bits, \
                octet_length(x'') AS empty_binary_bytes, \
                bit_length(CAST(NULL AS STRING)) AS null_string_bits, \
                octet_length(CAST(NULL AS BINARY)) AS null_binary_bytes",
        )
        .await
        .expect("bit_length/octet_length SQL should plan")
        .collect()
        .await
        .expect("bit_length/octet_length SQL should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    assert_eq!(int_values(batch.column(0).as_ref()), vec![Some(40)]);
    assert_eq!(int_values(batch.column(1).as_ref()), vec![Some(6)]);
    assert_eq!(int_values(batch.column(2).as_ref()), vec![Some(24)]);
    assert_eq!(int_values(batch.column(3).as_ref()), vec![Some(3)]);
    assert_eq!(int_values(batch.column(4).as_ref()), vec![Some(0)]);
    assert_eq!(int_values(batch.column(5).as_ref()), vec![Some(0)]);
    assert_eq!(int_values(batch.column(6).as_ref()), vec![None]);
    assert_eq!(int_values(batch.column(7).as_ref()), vec![None]);
}

#[tokio::test]
async fn byte_length_functions_accept_view_and_large_arrow_types() {
    let mut view_string = StringViewBuilder::new();
    view_string.append_value("é ");
    let large_string = LargeStringArray::from(vec![Some("é "), None]);
    let mut view_binary = BinaryViewBuilder::new();
    view_binary.append_value([0xc3_u8, 0xa9, 0]);
    view_binary.append_null();
    let mut large_binary = LargeBinaryBuilder::new();
    large_binary.append_value([0xc3_u8, 0xa9, 0]);
    large_binary.append_null();
    let mut view_string_nullable = StringViewBuilder::new();
    view_string_nullable.append_value("é ");
    view_string_nullable.append_null();

    let schema = Arc::new(Schema::new(vec![
        Field::new("view_string", DataType::Utf8View, true),
        Field::new("large_string", DataType::LargeUtf8, true),
        Field::new("view_binary", DataType::BinaryView, true),
        Field::new("large_binary", DataType::LargeBinary, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(view_string_nullable.finish()),
            Arc::new(large_string),
            Arc::new(view_binary.finish()),
            Arc::new(large_binary.finish()),
        ],
    )
    .expect("view and large string/binary batch should be valid");
    let session = NativeSession::new();
    session
        .register_batch("byte_length_types", batch)
        .expect("register view and large columns");
    let batches = session
        .sql(
            "SELECT bit_length(view_string), octet_length(view_string), \
                    bit_length(large_string), octet_length(large_string), \
                    bit_length(view_binary), octet_length(view_binary), \
                    bit_length(large_binary), octet_length(large_binary) \
             FROM byte_length_types",
        )
        .await
        .expect("byte length functions should plan for view and large arrays")
        .collect()
        .await
        .expect("byte length functions should execute for view and large arrays");
    let columns = batches[0].columns();
    assert_eq!(int_values(columns[0].as_ref()), vec![Some(24), None]);
    assert_eq!(int_values(columns[1].as_ref()), vec![Some(3), None]);
    assert_eq!(int_values(columns[2].as_ref()), vec![Some(24), None]);
    assert_eq!(int_values(columns[3].as_ref()), vec![Some(3), None]);
    assert_eq!(int_values(columns[4].as_ref()), vec![Some(24), None]);
    assert_eq!(int_values(columns[5].as_ref()), vec![Some(3), None]);
    assert_eq!(int_values(columns[6].as_ref()), vec![Some(24), None]);
    assert_eq!(int_values(columns[7].as_ref()), vec![Some(3), None]);
}
