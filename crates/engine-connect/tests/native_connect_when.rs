use datafusion::arrow::array::{Array, Float64Array, Int32Array, StringArray};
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

fn boolean_literal(value: bool) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(value)),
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

fn double_literal(value: f64) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Double(value)),
            },
        )),
    }
}

fn function(arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "when".to_owned(),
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

#[tokio::test]
async fn connect_when_lowers_ordered_conditions_and_optional_otherwise() {
    let input = sql_relation(
        "SELECT CAST(NULL AS BOOLEAN) AS null_condition, \
                CAST(NULL AS BOOLEAN) AS another_null_condition",
    );
    let expressions = vec![
        alias(
            function(vec![boolean_literal(true), string_literal("matched")]),
            "true_without_otherwise",
        ),
        alias(
            function(vec![boolean_literal(false), string_literal("unmatched")]),
            "false_without_otherwise",
        ),
        alias(
            function(vec![
                attribute("null_condition"),
                string_literal("null_is_not_true"),
            ]),
            "null_without_otherwise",
        ),
        alias(
            function(vec![
                boolean_literal(false),
                string_literal("first"),
                boolean_literal(true),
                string_literal("second"),
                string_literal("otherwise"),
            ]),
            "ordered_branches_with_otherwise",
        ),
        alias(
            function(vec![
                attribute("another_null_condition"),
                int_literal(10),
                int_literal(20),
            ]),
            "null_condition_with_otherwise",
        ),
        alias(
            function(vec![
                boolean_literal(true),
                int_literal(1),
                boolean_literal(false),
                double_literal(2.5),
                double_literal(3.5),
            ]),
            "numeric_branch_coercion",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should lower when into a CASE expression");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for index in 0..4 {
        assert_eq!(batch.column(index).data_type(), &DataType::Utf8);
    }
    assert_eq!(batch.column(4).data_type(), &DataType::Int32);
    assert_eq!(batch.column(5).data_type(), &DataType::Float64);
    let strings = batch.columns()[..4]
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("string when branches should return STRING")
        })
        .collect::<Vec<_>>();
    assert_eq!(strings[0].value(0), "matched");
    assert!(strings[1].is_null(0));
    assert!(strings[2].is_null(0));
    assert_eq!(strings[3].value(0), "second");
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("integer when branches should return INT")
            .value(0),
        20
    );
    assert_eq!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("mixed numeric when branches should coerce to DOUBLE")
            .value(0),
        1.0
    );
}
