use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

fn lambda(names: &[&str], body: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::LambdaFunction(Box::new(
            proto::expression::LambdaFunction {
                function: Some(Box::new(body)),
                arguments: names
                    .iter()
                    .map(|name| proto::expression::UnresolvedNamedLambdaVariable {
                        name_parts: vec![(*name).to_owned()],
                    })
                    .collect(),
            },
        ))),
    }
}

#[tokio::test]
async fn connect_filter_supports_element_and_index_lambdas_with_nulls() {
    let input = sql_relation(
        "SELECT array(0, CAST(NULL AS INT), 2, 3) AS values, \
                CAST(NULL AS ARRAY<INT>) AS missing, \
                CAST(array() AS ARRAY<INT>) AS empty",
    );
    let element_filter = function(
        "filter",
        vec![
            attribute("values"),
            lambda(&["x"], function(">", vec![attribute("x"), int_literal(1)])),
        ],
    );
    let indexed_filter = function(
        "filter",
        vec![
            attribute("values"),
            lambda(
                &["x", "i"],
                function(">=", vec![attribute("x"), attribute("i")]),
            ),
        ],
    );
    let null_filter = function(
        "filter",
        vec![
            attribute("values"),
            lambda(&["x"], function("is_not_null", vec![attribute("x")])),
        ],
    );
    let null_array_filter = function(
        "filter",
        vec![
            attribute("missing"),
            lambda(&["x"], function(">", vec![attribute("x"), int_literal(1)])),
        ],
    );
    let empty_filter = function(
        "filter",
        vec![
            attribute("empty"),
            lambda(&["x"], function(">", vec![attribute("x"), int_literal(1)])),
        ],
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        alias(element_filter, "greater"),
                        alias(indexed_filter, "greater_than_index"),
                        alias(null_filter, "non_null"),
                        alias(null_array_filter, "null_array"),
                        alias(empty_filter, "empty_array"),
                    ],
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
        .expect("Connect filter should execute natively");
    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            let DataType::List(field) = column.data_type() else {
                panic!("filter should return LIST, got {}", column.data_type());
            };
            assert_eq!(field.data_type(), &DataType::Int32);
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("filter should return an array")
        })
        .collect::<Vec<_>>();
    let values = |index: usize| {
        arrays[index]
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("filter preserves INT element type")
    };

    assert_eq!(arrays[0].value_length(0), 2);
    assert_eq!(&values(0).values()[..], &[2, 3]);
    assert_eq!(arrays[1].value_length(0), 3);
    assert_eq!(&values(1).values()[..], &[0, 2, 3]);
    assert_eq!(arrays[2].value_length(0), 3);
    assert_eq!(&values(2).values()[..], &[0, 2, 3]);
    assert!(arrays[3].is_null(0));
    assert_eq!(arrays[4].value_length(0), 0);
}
