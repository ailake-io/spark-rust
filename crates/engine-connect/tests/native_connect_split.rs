use datafusion::arrow::array::{Array, ListArray, StringArray};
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

fn split_values(array: &dyn Array, row: usize) -> Option<Vec<String>> {
    let values = array
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("split should return ARRAY<STRING>");
    if values.is_null(row) {
        return None;
    }
    let item_values = values.value(row);
    let items = item_values
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("split array elements should be STRING");
    Some(
        (0..items.len())
            .map(|index| items.value(index).to_owned())
            .collect(),
    )
}

#[tokio::test]
async fn connect_split_matches_spark_limit_and_zero_width_semantics() {
    let input = sql_relation(
        "SELECT 'a,b,' AS comma_text, ',' AS comma_pattern, \
                'abc' AS text, '(?=b)' AS zero_width_pattern, '' AS empty_pattern",
    );
    let expressions = vec![
        alias(
            function(
                "split",
                vec![attribute("comma_text"), attribute("comma_pattern")],
            ),
            "default_limit",
        ),
        alias(
            function(
                "split",
                vec![
                    attribute("comma_text"),
                    attribute("comma_pattern"),
                    int_literal(-1),
                ],
            ),
            "negative_one_limit",
        ),
        alias(
            function(
                "split",
                vec![
                    attribute("comma_text"),
                    attribute("comma_pattern"),
                    int_literal(0),
                ],
            ),
            "zero_limit",
        ),
        alias(
            function(
                "split",
                vec![
                    attribute("comma_text"),
                    attribute("comma_pattern"),
                    int_literal(2),
                ],
            ),
            "positive_limit",
        ),
        alias(
            function(
                "split",
                vec![attribute("text"), attribute("zero_width_pattern")],
            ),
            "zero_width",
        ),
        alias(
            function("split", vec![attribute("text"), attribute("empty_pattern")]),
            "empty_pattern",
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
        .expect("Connect should resolve split natively");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::List(_)));
    }
    let expected = [
        Some(vec!["a", "b", ""]),
        Some(vec!["a", "b", ""]),
        Some(vec!["a", "b"]),
        Some(vec!["a", "b,"]),
        Some(vec!["a", "bc"]),
        Some(vec!["a", "b", "c", ""]),
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(
            split_values(column.as_ref(), 0),
            expected.map(|values| values.into_iter().map(str::to_owned).collect())
        );
    }
}

#[tokio::test]
async fn connect_split_propagates_null_and_rejects_invalid_patterns() {
    let input = sql_relation(
        "SELECT CAST(NULL AS STRING) AS null_text, 'a,b' AS text, \
                CAST(NULL AS STRING) AS null_pattern, ',' AS pattern, \
                CAST(NULL AS INT) AS null_limit",
    );
    let expressions = vec![
        alias(
            function("split", vec![attribute("null_text"), attribute("pattern")]),
            "null_input",
        ),
        alias(
            function("split", vec![attribute("text"), attribute("null_pattern")]),
            "null_pattern",
        ),
        alias(
            function(
                "split",
                vec![
                    attribute("text"),
                    attribute("pattern"),
                    attribute("null_limit"),
                ],
            ),
            "null_limit",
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
        .expect("Connect split should propagate NULL arguments");
    for column in batches[0].columns() {
        assert!(column.is_null(0), "NULL split argument should yield NULL");
    }

    let input = sql_relation("SELECT 'abc' AS text, '[' AS invalid_pattern");
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![alias(
            function(
                "split",
                vec![attribute("text"), attribute("invalid_pattern")],
            ),
            "invalid_split",
        )],
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
        })),
    };
    let error = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect_err("invalid regular expression should fail");
    assert!(
        error.to_string().contains("regular expression"),
        "unexpected error: {error}"
    );
}
