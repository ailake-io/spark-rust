use datafusion::arrow::array::{Array, Int32Array};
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

fn date_function(name: &str, end: &str, start: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(end), attribute(start)],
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
async fn connect_datediff_matches_sql_date_and_timestamp_semantics() {
    let input = sql_relation(
        "SELECT \
            DATE '2024-01-03' AS end_date, \
            DATE '2024-01-01' AS start_date, \
            TIMESTAMP '2024-01-03 00:01:00' AS end_timestamp, \
            TIMESTAMP '2024-01-01 23:59:00' AS start_timestamp, \
            CAST(NULL AS DATE) AS null_date",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        alias(
                            date_function("date_diff", "end_date", "start_date"),
                            "date_diff_forward",
                        ),
                        alias(
                            date_function("datediff", "end_date", "start_date"),
                            "forward",
                        ),
                        alias(
                            date_function("datediff", "start_date", "end_date"),
                            "reverse",
                        ),
                        alias(
                            date_function("datediff", "end_timestamp", "start_timestamp"),
                            "timestamp_days",
                        ),
                        alias(
                            date_function("datediff", "end_date", "start_timestamp"),
                            "mixed_days",
                        ),
                        alias(
                            date_function("datediff", "null_date", "start_date"),
                            "null_end",
                        ),
                        alias(
                            date_function("datediff", "end_date", "null_date"),
                            "null_start",
                        ),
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
        .expect("Connect should execute datediff");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("datediff returns INT")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 2);
    assert_eq!(values[1].value(0), 2);
    assert_eq!(values[2].value(0), -2);
    assert_eq!(values[3].value(0), 2);
    assert_eq!(values[4].value(0), 2);
    assert!(values[5].is_null(0));
    assert!(values[6].is_null(0));
}
