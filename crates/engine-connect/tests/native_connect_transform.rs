use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

fn transform(array_name: &str) -> proto::Expression {
    let body = function("+", vec![attribute("x"), int_literal(10)]);
    let lambda = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::LambdaFunction(Box::new(
            proto::expression::LambdaFunction {
                function: Some(Box::new(body)),
                arguments: vec![proto::expression::UnresolvedNamedLambdaVariable {
                    name_parts: vec!["x".to_owned()],
                }],
            },
        ))),
    };
    function("transform", vec![attribute(array_name), lambda])
}

#[tokio::test]
async fn connect_transform_preserves_element_type_nulls_and_null_arrays() {
    let input = sql_relation(
        "SELECT array(CAST(1 AS INT), CAST(NULL AS INT), CAST(3 AS INT)) AS values, \
                CAST(NULL AS ARRAY<INT>) AS missing",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![transform("values"), transform("missing")],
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
        .expect("Connect transform should execute natively");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<ListArray>().unwrap())
        .collect::<Vec<_>>();
    let shifted = arrays[0]
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(shifted.value(0), 11);
    assert!(shifted.is_null(1));
    assert_eq!(shifted.value(2), 13);
    assert!(arrays[1].is_null(0));
}
