use datafusion::arrow::array::{Array, ListArray, StringArray, StringViewArray};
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

fn list_strings(array: &dyn Array, row: usize) -> Option<Vec<Option<String>>> {
    let values = array
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("regexp_extract_all should return ARRAY<STRING>");
    if values.is_null(row) {
        return None;
    }
    let elements = values.value(row);
    Some(
        (0..elements.len())
            .map(|index| string_value(elements.as_ref(), index).map(str::to_owned))
            .collect(),
    )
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

fn int_literal(value: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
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

fn extract(input: &str, pattern: &str, index: Option<i32>) -> proto::Expression {
    let mut arguments = vec![attribute(input), string_literal(pattern)];
    if let Some(index) = index {
        arguments.push(int_literal(index));
    }
    function("regexp_extract", arguments)
}

fn extract_all(input: &str, pattern: &str, index: Option<i32>) -> proto::Expression {
    let mut arguments = vec![attribute(input), string_literal(pattern)];
    if let Some(index) = index {
        arguments.push(int_literal(index));
    }
    function("regexp_extract_all", arguments)
}

#[tokio::test]
async fn connect_regexp_extract_matches_spark_capture_null_and_unicode_semantics() {
    let input = sql_relation(
        "SELECT '100-200' AS pair, 'ac' AS optional, 'abc' AS no_match, \
                '😀A中' AS unicode, CAST(NULL AS STRING) AS null_input, \
                CAST(NULL AS STRING) AS null_pattern, CAST(NULL AS INT) AS null_index, \
                'a1 b2' AS pairs, 'ac abc' AS optional_sequence, 'xyz' AS no_match_sequence",
    );
    let expressions = vec![
        alias(extract("pair", "([0-9]+)-([0-9]+)", None), "default_group"),
        alias(
            extract("pair", "([0-9]+)-([0-9]+)", Some(2)),
            "second_group",
        ),
        alias(extract("pair", "([0-9]+)-([0-9]+)", Some(0)), "whole_match"),
        alias(
            extract("optional", "(a)(b)?c", Some(2)),
            "unmatched_optional",
        ),
        alias(extract("no_match", "([0-9]+)", Some(1)), "no_match"),
        alias(
            extract("unicode", "(😀)(A)(中)", Some(1)),
            "supplementary_group",
        ),
        alias(extract("unicode", "(😀)(A)(中)", Some(3)), "cjk_group"),
        alias(
            function(
                "regexp_extract",
                vec![
                    attribute("null_input"),
                    string_literal("(a)"),
                    int_literal(1),
                ],
            ),
            "null_input",
        ),
        alias(
            function(
                "regexp_extract",
                vec![attribute("pair"), attribute("null_pattern"), int_literal(1)],
            ),
            "null_pattern",
        ),
        alias(
            function(
                "regexp_extract",
                vec![
                    attribute("pair"),
                    string_literal("(a)"),
                    attribute("null_index"),
                ],
            ),
            "null_index",
        ),
        alias(
            extract_all("pairs", "([a-z])([0-9])", None),
            "all_default_group",
        ),
        alias(
            extract_all("pairs", "([a-z])([0-9])", Some(2)),
            "all_second_group",
        ),
        alias(
            extract_all("optional_sequence", "a(b)?c", Some(1)),
            "all_optional_group",
        ),
        alias(
            extract_all("no_match_sequence", "([0-9]+)", Some(1)),
            "all_no_match",
        ),
        alias(
            function(
                "regexp_extract_all",
                vec![
                    attribute("null_input"),
                    string_literal("(a)"),
                    int_literal(1),
                ],
            ),
            "all_null_input",
        ),
        alias(
            function(
                "regexp_extract_all",
                vec![
                    attribute("pairs"),
                    string_literal("([a-z])"),
                    attribute("null_index"),
                ],
            ),
            "all_null_index",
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
        .expect("Connect should resolve regexp_extract UDFs natively");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 16);
    for column in batch.columns().iter().take(10) {
        assert!(matches!(
            column.data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
    }
    for column in batch.columns().iter().skip(10) {
        let DataType::List(item) = column.data_type() else {
            panic!(
                "regexp_extract_all should return ARRAY<STRING>, got {}",
                column.data_type()
            );
        };
        assert!(matches!(
            item.data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
    }

    let expected_scalars = [
        Some("100"),
        Some("200"),
        Some("100-200"),
        Some(""),
        Some(""),
        Some("😀"),
        Some("中"),
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().take(10).zip(expected_scalars) {
        assert_eq!(string_value(column.as_ref(), 0), expected);
    }

    let expected_lists = [
        Some(vec![Some("a".to_owned()), Some("b".to_owned())]),
        Some(vec![Some("1".to_owned()), Some("2".to_owned())]),
        Some(vec![Some("".to_owned()), Some("b".to_owned())]),
        Some(vec![]),
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().skip(10).zip(expected_lists) {
        assert_eq!(list_strings(column.as_ref(), 0), expected);
    }
}
