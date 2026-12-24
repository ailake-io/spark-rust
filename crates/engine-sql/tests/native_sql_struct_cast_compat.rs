use datafusion::arrow::array::{Array, Int64Array, StructArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn casts_struct_fields_by_position_and_renames_nested_fields() {
    let query = NativeSession::new()
        .sql(
            "SELECT CAST(\
                named_struct('a', CAST(7 AS INT), 'nested', named_struct('b', CAST(9 AS INT))) \
                AS STRUCT<x: BIGINT, renamed: STRUCT<y: BIGINT>>\
            ) AS value",
        )
        .await
        .expect("positional struct cast should plan");
    let schema = query
        .checked_arrow_schema()
        .expect("positional struct cast should analyze");
    let DataType::Struct(fields) = schema.field(0).data_type() else {
        panic!("expected STRUCT, got {:?}", schema.field(0).data_type());
    };
    assert_eq!(fields[0].name(), "x");
    assert_eq!(fields[1].name(), "renamed");
    let DataType::Struct(nested) = fields[1].data_type() else {
        panic!("expected nested STRUCT, got {:?}", fields[1].data_type());
    };
    assert_eq!(nested[0].name(), "y");

    let batches = query.collect().await.expect("struct cast should execute");
    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("cast should return STRUCT");
    assert_eq!(
        value
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        7
    );
    let nested = value
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("nested value should remain STRUCT");
    assert_eq!(
        nested
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        9
    );
}
