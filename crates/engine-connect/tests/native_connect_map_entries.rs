use datafusion::arrow::array::{
    Array, Int32Array, ListArray, StringArray, StringViewArray, StructArray,
};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!(
            "expected Spark STRING physical type, got {}",
            array.data_type()
        );
    }
}

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn function(name: &str, argument: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![argument],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn alias(expression: proto::Expression, name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec![name.to_owned()],
                metadata: None,
            },
        ))),
    }
}

#[tokio::test]
async fn connect_map_entries_returns_spark_key_value_structs() {
    let input = sql_relation(
        "SELECT map(2, 'b', 1, CAST(NULL AS STRING)) AS populated, \
                map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS empty_map, \
                CAST(NULL AS MAP<INT, STRING>) AS null_map",
    );
    let expressions = vec![
        alias(function("map_entries", attribute("populated")), "entries"),
        alias(
            function("map_entries", attribute("empty_map")),
            "empty_entries",
        ),
        alias(
            function("map_entries", attribute("null_map")),
            "null_entries",
        ),
    ];
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve map_entries with native Rust UDF");
    let batch = &batches[0];

    let schema = batch.schema();
    let DataType::List(item) = schema.field(0).data_type() else {
        panic!(
            "Spark map_entries result should be ARRAY, got {:?}",
            batch.schema().field(0).data_type()
        );
    };
    let DataType::Struct(fields) = item.data_type() else {
        panic!(
            "Spark map_entries array element should be STRUCT, got {:?}",
            item.data_type()
        );
    };
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0].name(), "key");
    assert_eq!(fields[0].data_type(), &DataType::Int32);
    assert!(!fields[0].is_nullable());
    assert_eq!(fields[1].name(), "value");
    assert!(matches!(
        fields[1].data_type(),
        DataType::Utf8 | DataType::Utf8View
    ));
    assert!(fields[1].is_nullable());

    let entries = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("map_entries result should be a list");
    assert!(!entries.is_null(0));
    let entry_values = entries.value(0);
    let structs = entry_values
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("map_entries list items should be structs");
    let keys = structs
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("keys should retain INT type");
    let mut observed = (0..structs.len())
        .map(|row| {
            (
                keys.value(row),
                string_value(structs.column(1).as_ref(), row).map(str::to_owned),
            )
        })
        .collect::<Vec<_>>();
    observed.sort_by_key(|entry| entry.0);
    assert_eq!(observed, vec![(1, None), (2, Some("b".to_owned()))]);

    let empty = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("empty map result should be a list");
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);
    let null = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("NULL map result should retain ARRAY type");
    assert!(null.is_null(0));
}
