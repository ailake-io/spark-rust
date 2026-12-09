use datafusion::arrow::array::Int32Array;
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

#[tokio::test]
async fn spark_connect_expression_string_used_by_select_expr_executes_natively() {
    let input = sql_relation("SELECT CAST(3 AS INT) AS age");
    let expression = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::ExpressionString(
            proto::expression::ExpressionString {
                expression: "age * 2 AS doubled".to_owned(),
            },
        )),
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions: vec![
                    expression,
                    proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::ExpressionString(
                            proto::expression::ExpressionString {
                                expression: "CAST(NULL AS INT) AS missing".to_owned(),
                            },
                        )),
                    },
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await;
    let batches = batches.expect("Spark selectExpr SQL text should execute natively");
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "doubled");
    assert_eq!(batch.schema().field(1).name(), "missing");
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT expression should remain INT")
            .value(0),
        6
    );
    assert!(batch.column(1).is_null(0));
}
