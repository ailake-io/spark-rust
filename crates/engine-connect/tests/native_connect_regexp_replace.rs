use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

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
async fn connect_regexp_replace_uses_code_point_position_and_replaces_all_matches() {
    let input = sql_relation(
        "SELECT '😀aXa' AS emoji_text, 'a' AS letter, 'Z' AS replacement, CAST(3 AS INT) AS pos, \
                '100-200-300' AS numbers, '([0-9]+)' AS digit_pattern, '[$1]' AS group_replacement, \
                CAST(5 AS INT) AS number_pos, CAST(NULL AS STRING) AS null_text, \
                CAST(NULL AS INT) AS null_pos",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(
                function(
                    "regexp_replace",
                    vec![
                        attribute("emoji_text"),
                        attribute("letter"),
                        attribute("replacement"),
                        attribute("pos"),
                    ],
                ),
                "after_emoji",
            ),
            alias(
                function(
                    "regexp_replace",
                    vec![
                        attribute("numbers"),
                        attribute("digit_pattern"),
                        attribute("group_replacement"),
                        attribute("number_pos"),
                    ],
                ),
                "all_matches_from_position",
            ),
            alias(
                function(
                    "regexp_replace",
                    vec![
                        attribute("null_text"),
                        attribute("letter"),
                        attribute("replacement"),
                        attribute("pos"),
                    ],
                ),
                "null_input",
            ),
            alias(
                function(
                    "regexp_replace",
                    vec![
                        attribute("emoji_text"),
                        attribute("letter"),
                        attribute("replacement"),
                        attribute("null_pos"),
                    ],
                ),
                "null_position",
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
        .expect("Connect should resolve regexp_replace natively");
    let batch = &batches[0];
    let strings = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("regexp_replace returns STRING")
        })
        .collect::<Vec<_>>();

    // Spark 4.3.0 position is 1-based by code point, not UTF-16 code unit;
    // all matches at/after that point are replaced.
    assert_eq!(strings[0].value(0), "😀aXZ");
    assert_eq!(strings[1].value(0), "100-[200]-[300]");
    assert!(strings[2].is_null(0));
    assert!(strings[3].is_null(0));
}

#[tokio::test]
async fn connect_regexp_replace_scalar_expression_handles_empty_input_batch() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "marker",
        DataType::Int32,
        true,
    )]));
    session
        .register_batch(
            "empty_regexp_replace_connect_input",
            RecordBatch::new_empty(schema),
        )
        .expect("empty input table should register");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(sql_relation(
            "SELECT regexp_replace('abc', 'b', 'X') AS replaced FROM empty_regexp_replace_connect_input",
        ))),
    };

    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect scalar regexp_replace should evaluate for empty input");

    assert!(batches.iter().all(|batch| batch.num_rows() == 0));
}
