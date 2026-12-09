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
async fn connect_array_intersect_and_except_keep_spark_results() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT array(CAST(2 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)) AS left_values, array(CAST(1 AS INT), CAST(NULL AS INT), CAST(2 AS INT)) AS common_values, array(CAST(NULL AS INT), CAST(2 AS INT)) AS remove_values",
                    ))),
                    expressions: vec![
                        function("array_intersect", "left_values", "common_values"),
                        function("array_except", "left_values", "remove_values"),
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
        .expect("Connect should execute array_intersect/except");

    let common = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_intersect returns ARRAY")
        .value(0);
    let common = common
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(common.len(), 3);
    assert_eq!(common.value(0), 2);
    assert!(common.is_null(1));
    assert_eq!(common.value(2), 1);

    let remaining = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_except returns ARRAY")
        .value(0);
    assert_eq!(
        remaining
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT array")
            .values(),
        &[1]
    );
}
