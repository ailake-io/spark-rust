use datafusion::arrow::array::{Array, StringArray, StringViewArray};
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

fn function(arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "split_part".to_owned(),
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
async fn connect_split_part_matches_spark_indices_empty_delimiter_and_nulls() {
    let input = sql_relation(
        "SELECT '11.12.13' AS dotted, '.' AS dot, \
                'left|right' AS unsplit, '' AS empty_delimiter, \
                '猫🍰東京🍰犬' AS unicode_text, '🍰' AS unicode_delimiter, \
                CAST(NULL AS STRING) AS null_text, \
                CAST(NULL AS STRING) AS null_delimiter, \
                CAST(NULL AS INT) AS null_index",
    );
    let expressions = vec![
        alias(
            function(vec![attribute("dotted"), attribute("dot"), int_literal(1)]),
            "first_part",
        ),
        alias(
            function(vec![attribute("dotted"), attribute("dot"), int_literal(-2)]),
            "negative_part",
        ),
        alias(
            function(vec![attribute("dotted"), attribute("dot"), int_literal(4)]),
            "out_of_range",
        ),
        alias(
            function(vec![attribute("unsplit"), attribute("dot"), int_literal(1)]),
            "missing_delimiter",
        ),
        alias(
            function(vec![
                attribute("unsplit"),
                attribute("empty_delimiter"),
                int_literal(-1),
            ]),
            "empty_delimiter",
        ),
        alias(
            function(vec![
                attribute("unicode_text"),
                attribute("unicode_delimiter"),
                int_literal(-2),
            ]),
            "unicode_negative",
        ),
        alias(
            function(vec![
                attribute("null_text"),
                attribute("dot"),
                int_literal(1),
            ]),
            "null_source",
        ),
        alias(
            function(vec![
                attribute("unsplit"),
                attribute("null_delimiter"),
                int_literal(1),
            ]),
            "null_delimiter",
        ),
        alias(
            function(vec![
                attribute("dotted"),
                attribute("dot"),
                attribute("null_index"),
            ]),
            "null_index",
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
        .expect("Connect should resolve split_part");

    let batch = &batches[0];
    let expected = [
        Some("11"),
        Some("12"),
        Some(""),
        Some("left|right"),
        Some("left|right"),
        Some("東京"),
        None,
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert!(matches!(
            column.data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        let actual = if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
            (!values.is_null(0)).then(|| values.value(0))
        } else {
            let values = column
                .as_any()
                .downcast_ref::<StringViewArray>()
                .expect("split_part should return STRING");
            (!values.is_null(0)).then(|| values.value(0))
        };
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn connect_split_part_rejects_zero_index_like_spark() {
    let input = sql_relation("SELECT 'a.b' AS source, '.' AS delimiter");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(
                        function(vec![
                            attribute("source"),
                            attribute("delimiter"),
                            int_literal(0),
                        ]),
                        "invalid_part",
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
    assert!(result.is_err(), "Spark split_part index zero is invalid");
}
