use datafusion::arrow::array::{Array, BooleanArray};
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

fn higher_order(
    name: &str,
    array: &str,
    variables: &[&str],
    predicate: proto::Expression,
) -> proto::Expression {
    function(name, vec![attribute(array), lambda(variables, predicate)])
}

#[tokio::test]
async fn connect_exists_and_forall_match_spark_null_empty_and_index_semantics() {
    let input = sql_relation(
        "SELECT \
            array(1, 3) AS no_even, \
            array(1, CAST(NULL AS INT), 3) AS unknown, \
            array(0, CAST(NULL AS INT), 2) AS nullish, \
            array(0, 1) AS indexed, \
            array(2, 4) AS all_positive, \
            CAST(array() AS ARRAY<INT>) AS empty, \
            CAST(NULL AS ARRAY<INT>) AS missing",
    );
    let expressions = vec![
        alias(
            higher_order(
                "exists",
                "no_even",
                &["x"],
                function(">", vec![attribute("x"), int_literal(3)]),
            ),
            "exists_false",
        ),
        alias(
            higher_order(
                "exists",
                "unknown",
                &["x"],
                function(">", vec![attribute("x"), int_literal(3)]),
            ),
            "exists_unknown",
        ),
        alias(
            higher_order(
                "exists",
                "nullish",
                &["x"],
                function("is_null", vec![attribute("x")]),
            ),
            "exists_null_member",
        ),
        alias(
            higher_order(
                "exists",
                "indexed",
                &["x", "i"],
                function("=", vec![attribute("x"), attribute("i")]),
            ),
            "exists_index_lambda",
        ),
        alias(
            higher_order(
                "exists",
                "empty",
                &["x"],
                function(">", vec![attribute("x"), int_literal(0)]),
            ),
            "exists_empty",
        ),
        alias(
            higher_order(
                "exists",
                "missing",
                &["x"],
                function(">", vec![attribute("x"), int_literal(0)]),
            ),
            "exists_null_array",
        ),
        alias(
            higher_order(
                "forall",
                "all_positive",
                &["x"],
                function(">", vec![attribute("x"), int_literal(0)]),
            ),
            "forall_true",
        ),
        alias(
            higher_order(
                "forall",
                "unknown",
                &["x"],
                function(">", vec![attribute("x"), int_literal(1)]),
            ),
            "forall_false_dominates_null",
        ),
        alias(
            higher_order(
                "forall",
                "unknown",
                &["x"],
                function(">", vec![attribute("x"), int_literal(0)]),
            ),
            "forall_unknown",
        ),
        alias(
            higher_order(
                "forall",
                "indexed",
                &["x", "i"],
                function("=", vec![attribute("x"), attribute("i")]),
            ),
            "forall_index_lambda",
        ),
        alias(
            higher_order(
                "forall",
                "empty",
                &["x"],
                function(">", vec![attribute("x"), int_literal(0)]),
            ),
            "forall_empty",
        ),
        alias(
            higher_order(
                "forall",
                "missing",
                &["x"],
                function(">", vec![attribute("x"), int_literal(0)]),
            ),
            "forall_null_array",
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
        .expect("Connect exists/forall should execute");
    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("exists/forall should return BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(!values[0].value(0));
    assert!(values[1].is_null(0));
    assert!(values[2].value(0));
    assert!(values[3].value(0));
    assert!(!values[4].value(0));
    assert!(values[5].is_null(0));
    assert!(values[6].value(0));
    assert!(!values[7].value(0));
    assert!(values[8].is_null(0));
    assert!(values[9].value(0));
    assert!(values[10].value(0));
    assert!(values[11].is_null(0));
}
