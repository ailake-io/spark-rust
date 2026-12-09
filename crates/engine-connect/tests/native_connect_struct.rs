use datafusion::arrow::array::{Array, Int32Array, StructArray};
use engine_connect::{ConnectSession, proto};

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

fn function(name: &str, arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments,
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

fn int_literal(value: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
            },
        )),
    }
}

#[tokio::test]
async fn connect_struct_preserves_input_field_names_types_and_null_values() {
    let input = sql_relation(
        "SELECT CAST(7 AS INT) AS item_id, CAST(NULL AS STRING) AS note, TRUE AS active",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(
                        function(
                            "struct",
                            vec![attribute("item_id"), attribute("note"), attribute("active")],
                        ),
                        "record",
                    )],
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
        .expect("Connect struct should resolve natively");
    let batch = &batches[0];
    let record = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct returns an Arrow struct");
    assert_eq!(
        record.fields().iter().map(|f| f.name()).collect::<Vec<_>>(),
        ["item_id", "note", "active"]
    );
    assert_eq!(record.num_columns(), 3);
    assert_eq!(
        record
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        7
    );
    assert!(record.column(1).is_null(0));
    assert!(
        record
            .column(2)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .unwrap()
            .value(0)
    );
}

#[tokio::test]
async fn connect_struct_uses_spark_names_for_aliased_and_unnamed_expressions() {
    let input = sql_relation("SELECT CAST(7 AS INT) AS item_id");
    let record = function(
        "struct",
        vec![int_literal(9), alias(attribute("item_id"), "renamed_id")],
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(record, "record")],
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
        .expect("Connect struct should resolve unnamed and aliased arguments");
    let record = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct returns an Arrow struct");
    assert_eq!(
        record
            .fields()
            .iter()
            .map(|field| field.name())
            .collect::<Vec<_>>(),
        ["col1", "renamed_id"]
    );
    assert_eq!(
        record
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        9
    );
    assert_eq!(
        record
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        7
    );
}
