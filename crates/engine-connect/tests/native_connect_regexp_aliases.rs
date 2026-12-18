use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn boolean_value(array: &dyn Array, row: usize) -> Option<bool> {
    let values = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("regexp aliases should return BOOLEAN");
    (!values.is_null(row)).then(|| values.value(row))
}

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

fn function(name: &str, input: proto::Expression, pattern: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![input, pattern],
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

fn root_project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    }
}

#[tokio::test]
async fn connect_regexp_and_rlike_match_regexp_like_semantics() {
    let input = sql_relation(
        "SELECT 'abc' AS text, 'x😀中y' AS unicode_text, \
                CAST(NULL AS STRING) AS null_input, CAST(NULL AS STRING) AS null_pattern",
    );
    let expressions = vec![
        alias(
            function("regexp", attribute("text"), string_literal("a.c")),
            "regexp_match",
        ),
        alias(
            function("regexp_like", attribute("text"), string_literal("a.c")),
            "regexp_like_match",
        ),
        alias(
            function("regexp", attribute("text"), string_literal("z")),
            "regexp_no_match",
        ),
        alias(
            function("rlike", attribute("unicode_text"), string_literal("😀中")),
            "rlike_unicode_match",
        ),
        alias(
            function("regexp", attribute("null_input"), string_literal("a")),
            "regexp_null_input",
        ),
        alias(
            function("rlike", attribute("text"), attribute("null_pattern")),
            "rlike_null_pattern",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve regexp and rlike aliases natively");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Boolean);
    }
    let expected = [Some(true), Some(true), Some(false), Some(true), None, None];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(boolean_value(column.as_ref(), 0), expected);
    }
}

#[tokio::test]
async fn connect_regexp_and_rlike_reject_invalid_patterns() {
    let input = sql_relation("SELECT 'abc' AS text");
    for name in ["regexp", "rlike"] {
        let plan = root_project(
            input.clone(),
            vec![alias(
                function(name, attribute("text"), string_literal("(")),
                "invalid_pattern",
            )],
        );
        let result = ConnectSession::new()
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await;
        let error = result.expect_err("invalid regular expression should fail");
        assert!(
            error
                .to_string()
                .contains("[INVALID_PARAMETER_VALUE.PATTERN]"),
            "{name}: {error}"
        );
    }
}
