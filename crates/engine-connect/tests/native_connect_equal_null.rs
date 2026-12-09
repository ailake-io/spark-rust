use datafusion::arrow::array::{Array, BooleanArray};
use engine_connect::{proto, ConnectSession};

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

fn function(name: &str, left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(left), attribute(right)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_equal_null_is_null_safe_and_returns_non_nullable_boolean() {
    let input =
        sql_relation("SELECT CAST(NULL AS INT) AS a, CAST(NULL AS INT) AS b, 1 AS c, 2 AS d");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        function("equal_null", "a", "b"),
                        function("equal_null", "a", "c"),
                        function("equal_null", "c", "d"),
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
        .expect("Connect equal_null should execute natively");
    let batch = &batches[0];
    for (index, expected) in [true, false, false].into_iter().enumerate() {
        let value = batch
            .column(index)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("equal_null returns BOOLEAN");
        assert_eq!(value.null_count(), 0);
        assert_eq!(value.value(0), expected);
    }
}
