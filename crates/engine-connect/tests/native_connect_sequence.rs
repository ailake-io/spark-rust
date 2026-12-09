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

fn sequence(start: &str, stop: &str, step: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "sequence".to_owned(),
                arguments: vec![attribute(start), attribute(stop), attribute(step)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn values(array: &ListArray) -> Vec<i32> {
    array
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("sequence returns INT elements")
        .values()
        .to_vec()
}

#[tokio::test]
async fn connect_sequence_executes_integer_bounds_and_null_propagation() {
    let input = sql_relation(
        "SELECT \
            CAST(1 AS INT) AS up_start, CAST(5 AS INT) AS up_stop, CAST(2 AS INT) AS up_step, \
            CAST(5 AS INT) AS down_start, CAST(1 AS INT) AS down_stop, CAST(-2 AS INT) AS down_step, \
            CAST(NULL AS INT) AS null_step",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        sequence("up_start", "up_stop", "up_step"),
                        sequence("down_start", "down_stop", "down_step"),
                        sequence("up_start", "up_stop", "null_step"),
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
        .expect("Connect should execute sequence");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("sequence returns ARRAY")
        })
        .collect::<Vec<_>>();
    assert_eq!(values(arrays[0]), [1, 3, 5]);
    assert_eq!(values(arrays[1]), [5, 3, 1]);
    assert!(arrays[2].is_null(0));
}
