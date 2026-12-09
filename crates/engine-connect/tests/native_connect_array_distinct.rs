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

#[tokio::test]
async fn connect_array_distinct_preserves_order_and_one_null() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT array(CAST(1 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(NULL AS INT), CAST(2 AS INT)) AS values",
                    ))),
                    expressions: vec![proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                            proto::expression::UnresolvedFunction {
                                function_name: "array_distinct".to_owned(),
                                arguments: vec![attribute("values")],
                                is_distinct: false,
                                is_user_defined_function: false,
                                is_internal: None,
                            },
                        )),
                    }],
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
        .expect("Connect should execute array_distinct natively");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_distinct returns ARRAY")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(values.len(), 3);
    assert_eq!(values.value(0), 1);
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 2);
}
