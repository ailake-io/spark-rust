use datafusion::arrow::array::{Array, BinaryArray, StringArray};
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
async fn connect_overlay_matches_string_binary_unicode_and_null_semantics() {
    let input = sql_relation(
        "SELECT 'abcdef' AS text, 'XY' AS text_replacement, \
                x'616263646566' AS bytes, x'5859' AS byte_replacement, \
                CAST(2 AS INT) AS pos, CAST(0 AS INT) AS zero_len, \
                CAST(3 AS INT) AS positive_len, CAST(-2 AS INT) AS negative_len, \
                '😀abc' AS unicode_text, '猫' AS unicode_replacement, \
                CAST(1 AS INT) AS unicode_pos, \
                CAST(NULL AS STRING) AS null_text, CAST(NULL AS INT) AS null_int",
    );
    let overlay = |args: Vec<proto::Expression>, name: &str| alias(function("overlay", args), name);
    let expressions = vec![
        overlay(
            vec![
                attribute("text"),
                attribute("text_replacement"),
                attribute("pos"),
            ],
            "string_default",
        ),
        overlay(
            vec![
                attribute("text"),
                attribute("text_replacement"),
                attribute("pos"),
                attribute("zero_len"),
            ],
            "string_zero_len",
        ),
        overlay(
            vec![
                attribute("text"),
                attribute("text_replacement"),
                attribute("pos"),
                attribute("positive_len"),
            ],
            "string_positive_len",
        ),
        overlay(
            vec![
                attribute("text"),
                attribute("text_replacement"),
                attribute("pos"),
                attribute("negative_len"),
            ],
            "string_negative_len",
        ),
        overlay(
            vec![
                attribute("bytes"),
                attribute("byte_replacement"),
                attribute("pos"),
            ],
            "binary_default",
        ),
        overlay(
            vec![
                attribute("bytes"),
                attribute("byte_replacement"),
                attribute("pos"),
                attribute("zero_len"),
            ],
            "binary_zero_len",
        ),
        overlay(
            vec![
                attribute("bytes"),
                attribute("byte_replacement"),
                attribute("pos"),
                attribute("positive_len"),
            ],
            "binary_positive_len",
        ),
        overlay(
            vec![
                attribute("bytes"),
                attribute("byte_replacement"),
                attribute("pos"),
                attribute("negative_len"),
            ],
            "binary_negative_len",
        ),
        overlay(
            vec![
                attribute("unicode_text"),
                attribute("unicode_replacement"),
                attribute("pos"),
                attribute("unicode_pos"),
            ],
            "unicode_overlay",
        ),
        overlay(
            vec![
                attribute("null_text"),
                attribute("text_replacement"),
                attribute("pos"),
            ],
            "null_input",
        ),
        overlay(
            vec![attribute("text"), attribute("null_text"), attribute("pos")],
            "null_replacement",
        ),
        overlay(
            vec![
                attribute("text"),
                attribute("text_replacement"),
                attribute("null_int"),
            ],
            "null_position",
        ),
        overlay(
            vec![
                attribute("text"),
                attribute("text_replacement"),
                attribute("pos"),
                attribute("null_int"),
            ],
            "null_length",
        ),
    ];
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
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
        .expect("Connect should resolve overlay natively");

    let batch = &batches[0];
    let strings = (0..4)
        .chain(8..13)
        .map(|column| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("STRING overlay should preserve STRING type")
        })
        .collect::<Vec<_>>();
    assert_eq!(strings[0].value(0), "aXYdef");
    assert_eq!(strings[1].value(0), "aXYbcdef");
    assert_eq!(strings[2].value(0), "aXYef");
    assert_eq!(strings[3].value(0), "aXYdef");
    assert_eq!(strings[4].value(0), "😀猫bc");
    for values in &strings[5..] {
        assert!(values.is_null(0));
    }

    let binaries = (4..8)
        .map(|column| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("BINARY overlay should preserve BINARY type")
        })
        .collect::<Vec<_>>();
    assert_eq!(binaries[0].value(0), b"aXYdef");
    assert_eq!(binaries[1].value(0), b"aXYbcdef");
    assert_eq!(binaries[2].value(0), b"aXYef");
    assert_eq!(binaries[3].value(0), b"aXYdef");
}
