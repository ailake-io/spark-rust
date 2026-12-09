use datafusion::arrow::array::{Array, StringArray};
use engine_connect::{ConnectSession, proto};

fn relation(query: &str) -> proto::Relation {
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
async fn connect_replace_uses_spark_optional_replacement_and_null_semantics() {
    let input = relation("SELECT 'aééz' AS text, CAST(NULL AS STRING) AS null_text, 'é' AS needle");
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(
                function(
                    "replace",
                    vec![
                        attribute("text"),
                        attribute("needle"),
                        attribute("null_text"),
                    ],
                ),
                "null_replacement",
            ),
            alias(
                function("replace", vec![attribute("text"), attribute("needle")]),
                "omitted_replacement",
            ),
            alias(
                function(
                    "replace",
                    vec![attribute("text"), attribute("needle"), attribute("needle")],
                ),
                "unicode_replacement",
            ),
        ],
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve replace natively");
    let batch = &batches[0];
    let strings = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("replace returns STRING")
        })
        .collect::<Vec<_>>();
    assert!(strings[0].is_null(0));
    assert_eq!(strings[1].value(0), "az");
    assert_eq!(strings[2].value(0), "aééz");
}
