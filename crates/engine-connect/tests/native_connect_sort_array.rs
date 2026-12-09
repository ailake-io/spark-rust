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
async fn connect_sort_array_sorts_ascending_with_null_first() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)) AS values",
                    ))),
                    expressions: vec![proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                            proto::expression::UnresolvedFunction {
                                function_name: "sort_array".to_owned(),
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
        .expect("Connect should execute sort_array");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("sort_array returns ARRAY")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert!(values.is_null(0));
    assert_eq!(values.value(1), 1);
    assert_eq!(values.value(2), 2);
    assert_eq!(values.value(3), 3);
}
