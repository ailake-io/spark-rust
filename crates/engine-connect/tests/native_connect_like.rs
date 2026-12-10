use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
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

fn string_literal(value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::String(
                    value.to_owned(),
                )),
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

fn root_project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    }
}

fn boolean_value(array: &dyn Array, row: usize) -> Option<bool> {
    let values = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("LIKE should return BOOLEAN");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn connect_like_supports_wildcards_escape_null_and_not() {
    let input = sql_relation(
        "SELECT 'Spark' AS text, 'S_park' AS escaped, CAST(NULL AS STRING) AS null_text",
    );
    let expressions = vec![
        alias(
            function("like", vec![attribute("text"), string_literal("S%")]),
            "prefix_match",
        ),
        alias(
            function(
                "like",
                vec![
                    attribute("escaped"),
                    string_literal("S#_%"),
                    string_literal("#"),
                ],
            ),
            "escaped_underscore",
        ),
        alias(
            function(
                "not",
                vec![function(
                    "like",
                    vec![attribute("text"), string_literal("z%")],
                )],
            ),
            "not_like",
        ),
        alias(
            function("like", vec![attribute("null_text"), string_literal("%")]),
            "null_like",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve Spark LIKE to the native Rust UDF");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 4);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Boolean);
    }
    assert_eq!(boolean_value(batch.column(0).as_ref(), 0), Some(true));
    assert_eq!(boolean_value(batch.column(1).as_ref(), 0), Some(true));
    assert_eq!(boolean_value(batch.column(2).as_ref(), 0), Some(true));
    assert_eq!(boolean_value(batch.column(3).as_ref(), 0), None);
}
