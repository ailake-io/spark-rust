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

fn function(name: &str, argument: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(argument)],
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
async fn connect_isnull_and_isnotnull_return_non_nullable_booleans_for_any_input_type() {
    let input = sql_relation(
        "SELECT \
            CAST(NULL AS INT) AS null_int, 7 AS non_null_int, \
            CAST(NULL AS STRING) AS null_string, 'spark' AS non_null_string, \
            CAST(NULL AS BOOLEAN) AS null_boolean, true AS non_null_boolean, \
            DATE '2024-01-01' AS non_null_date",
    );
    let expressions = vec![
        alias(function("isnull", "null_int"), "null_int_result"),
        alias(function("isnotnull", "null_int"), "null_int_not_result"),
        alias(function("isnull", "non_null_int"), "non_null_int_result"),
        alias(function("isnull", "null_string"), "null_string_result"),
        alias(
            function("isnotnull", "non_null_string"),
            "non_null_string_result",
        ),
        alias(function("isnull", "null_boolean"), "null_boolean_result"),
        alias(
            function("isnotnull", "non_null_boolean"),
            "non_null_boolean_result",
        ),
        alias(function("isnull", "non_null_date"), "non_null_date_result"),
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
        .expect("Connect should resolve isnull/isnotnull natively");
    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 8);
    let expected = [true, false, false, true, true, true, true, false];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Boolean);
        let values = column
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("isnull/isnotnull should return BOOLEAN");
        assert_eq!(values.value(0), expected);
        assert!(!values.is_null(0), "null predicate result must not be NULL");
    }
}

#[tokio::test]
async fn connect_isnull_and_isnotnull_reject_wrong_arity() {
    let input = sql_relation("SELECT 1 AS value");
    for (name, arguments) in [
        ("isnull", 0),
        ("isnull", 2),
        ("isnotnull", 0),
        ("isnotnull", 2),
    ] {
        let args = (0..arguments)
            .map(|_| attribute("value"))
            .collect::<Vec<_>>();
        let expression = proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: name.to_owned(),
                    arguments: args,
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                },
            )),
        };
        let project = proto::Project {
            input: Some(Box::new(input.clone())),
            expressions: vec![alias(expression, "invalid_arity")],
        };
        let plan = proto::Plan {
            op_type: Some(proto::plan::OpType::Root(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
            })),
        };
        let result = ConnectSession::new()
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await;
        assert!(
            result.is_err(),
            "expected wrong arity to fail: {name}/{arguments}"
        );
    }
}
