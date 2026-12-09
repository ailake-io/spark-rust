use datafusion::arrow::array::{Array, StringArray};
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

fn function(name: &str, input: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(input)],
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
async fn connect_sha_alias_matches_sha1_for_string_binary_utf8_and_null() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT 'Spark' AS s, CAST('Spark' AS BINARY) AS b, \
                                CAST(NULL AS BINARY) AS n, 'café' AS utf8",
                    ))),
                    expressions: vec![
                        alias(function("sha", "s"), "sha_string"),
                        alias(function("sha", "b"), "sha_binary"),
                        alias(function("sha", "utf8"), "sha_utf8"),
                        alias(function("sha", "n"), "sha_null"),
                        alias(function("sha1", "s"), "sha1_string"),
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
        .expect("Connect sha should resolve to the native SHA-1 implementation");

    let batch = &batches[0];
    let output = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("SHA output is a hex string")
        })
        .collect::<Vec<_>>();

    assert_eq!(
        output[0].value(0),
        "85f5955f4b27a9a4c2aab6ffe5d7189fc298b92c"
    );
    assert_eq!(output[1].value(0), output[0].value(0));
    assert_eq!(
        output[2].value(0),
        "f424452a9673918c6f09b0cdd35b20be8e6ae7d7"
    );
    assert!(output[3].is_null(0));
    assert_eq!(output[4].value(0), output[0].value(0));
}
