use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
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

fn string_literal(value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::String(
                    value.to_owned(),
                )),
            },
        )),
    }
}

fn function(arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "translate".to_owned(),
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
async fn connect_translate_replaces_unicode_codepoints_deletes_and_propagates_nulls() {
    let input = sql_relation(
        "SELECT 'banana' AS ascii_text, 'an' AS ascii_from, 'xy' AS ascii_to, \
                'é猫🐈' AS unicode_text, '猫🐈' AS unicode_from, 'λ' AS unicode_to, \
                CAST(NULL AS STRING) AS null_text, \
                CAST(NULL AS STRING) AS null_from, \
                CAST(NULL AS STRING) AS null_to",
    );
    let expressions = vec![
        alias(
            function(vec![
                attribute("ascii_text"),
                attribute("ascii_from"),
                attribute("ascii_to"),
            ]),
            "ascii_substitution",
        ),
        alias(
            function(vec![
                attribute("unicode_text"),
                attribute("unicode_from"),
                attribute("unicode_to"),
            ]),
            "unicode_codepoint_mapping_and_short_removal",
        ),
        alias(
            function(vec![
                string_literal("abcdef"),
                string_literal("abc"),
                string_literal("X"),
            ]),
            "short_mapping_removes_unmapped_targets",
        ),
        alias(
            function(vec![
                attribute("null_text"),
                attribute("ascii_from"),
                attribute("ascii_to"),
            ]),
            "null_input",
        ),
        alias(
            function(vec![
                attribute("ascii_text"),
                attribute("null_from"),
                attribute("ascii_to"),
            ]),
            "null_from_mapping",
        ),
        alias(
            function(vec![
                attribute("ascii_text"),
                attribute("ascii_from"),
                attribute("null_to"),
            ]),
            "null_to_mapping",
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
        .expect("Connect should resolve translate through the native Rust UDF");

    let batch = &batches[0];
    let expected = [Some("bxyxyx"), Some("éλ"), Some("Xdef"), None, None, None];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Utf8);
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("translate should return STRING");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
