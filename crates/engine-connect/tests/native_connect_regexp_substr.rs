use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!(
            "expected Spark STRING physical type, got {}",
            array.data_type()
        );
    }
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

fn function(input: proto::Expression, pattern: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "regexp_substr".to_owned(),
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

#[tokio::test]
async fn connect_regexp_substr_matches_spark_capture_null_and_unicode_semantics() {
    let input = sql_relation(
        "SELECT 'Steven Jones and Stephen Smith' AS text_capture, \
                'Ste(v|ph)en' AS pattern_capture, 'x😀A中y' AS unicode_input, \
                '(😀)(A中)' AS unicode_pattern, 'abc' AS no_match_input, \
                '[0-9]+' AS no_match_pattern, '' AS empty_input, 'a' AS empty_pattern, \
                '' AS empty_pattern_input, CAST(NULL AS STRING) AS null_input, \
                CAST(NULL AS STRING) AS null_pattern",
    );
    let expressions = vec![
        alias(
            function(attribute("text_capture"), attribute("pattern_capture")),
            "capture_match",
        ),
        alias(
            function(attribute("unicode_input"), attribute("unicode_pattern")),
            "unicode_match",
        ),
        alias(
            function(attribute("no_match_input"), attribute("no_match_pattern")),
            "no_match",
        ),
        alias(
            function(attribute("empty_input"), attribute("empty_pattern")),
            "empty_input",
        ),
        alias(
            function(attribute("empty_pattern_input"), string_literal("")),
            "empty_match",
        ),
        alias(
            function(attribute("null_input"), string_literal("a")),
            "null_input",
        ),
        alias(
            function(attribute("no_match_input"), attribute("null_pattern")),
            "null_pattern",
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
        .expect("Connect should resolve regexp_substr natively");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 7);
    for column in batch.columns() {
        assert!(matches!(
            column.data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
    }
    let expected = [
        Some("Steven"),
        Some("😀A中"),
        None,
        None,
        // Spark's regexp_substr is nullif(regexp_extract(..), ''): NULL.
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(string_value(column.as_ref(), 0), expected);
    }
}

#[tokio::test]
async fn connect_regexp_substr_rejects_invalid_pattern() {
    let input = sql_relation("SELECT 'abc' AS input");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(
                        function(attribute("input"), string_literal("(")),
                        "invalid_pattern",
                    )],
                },
            ))),
        })),
    };
    let result = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await;
    let error = result.expect_err("invalid regexp_substr pattern should fail");
    assert!(
        error
            .to_string()
            .contains("[INVALID_PARAMETER_VALUE.PATTERN]"),
        "unexpected error: {error}"
    );
}
