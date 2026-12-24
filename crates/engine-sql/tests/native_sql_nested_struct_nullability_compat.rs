use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn nested_inner_nullable(data_type: &DataType) -> bool {
    let DataType::Struct(outer) = data_type else {
        panic!("expected outer STRUCT, got {data_type:?}");
    };
    let DataType::Struct(inner) = outer[0].data_type() else {
        panic!("expected nested STRUCT, got {:?}", outer[0].data_type());
    };
    inner[0].is_nullable()
}

#[tokio::test]
async fn array_and_map_constructors_unify_nested_struct_nullability() {
    let query = NativeSession::new()
        .sql(
            "SELECT \
                array(\
                    named_struct('outer', named_struct('inner', CAST(1 AS INT))), \
                    named_struct('outer', named_struct('inner', CAST(NULL AS INT)))\
                ) AS array_values, \
                map(\
                    1, named_struct('outer', named_struct('inner', CAST(1 AS INT))), \
                    2, named_struct('outer', named_struct('inner', CAST(NULL AS INT)))\
                ) AS map_values",
        )
        .await
        .expect("nested structs should plan");
    let schema = query
        .checked_arrow_schema()
        .expect("nested struct schema should analyze");
    let DataType::List(array_item) = schema.field(0).data_type() else {
        panic!("expected array, got {:?}", schema.field(0).data_type());
    };
    assert!(nested_inner_nullable(array_item.data_type()));
    let DataType::Map(entries, _) = schema.field(1).data_type() else {
        panic!("expected map, got {:?}", schema.field(1).data_type());
    };
    let DataType::Struct(entry_fields) = entries.data_type() else {
        panic!("expected map entries, got {:?}", entries.data_type());
    };
    assert!(nested_inner_nullable(entry_fields[1].data_type()));

    query
        .collect()
        .await
        .expect("nested array and map should execute with the planned types");
}
