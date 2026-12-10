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

fn function(
    input: proto::Expression,
    delimiter: proto::Expression,
    count: proto::Expression,
) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "substring_index".to_owned(),
                arguments: vec![input, delimiter, count],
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
async fn connect_substring_index_matches_spark_unicode_and_boundary_semantics() {
    let input = sql_relation(
        "SELECT 'www.apache.org' AS example_text, '.' AS dot, \
                '猫🍰東京🍰犬' AS unicode_text, '🍰' AS unicode_delimiter, \
                'a/b/c' AS slash_text, '/' AS slash, \
                'A.B.C' AS mixed_case_text, 'b' AS lowercase_delimiter, \
                CAST(NULL AS STRING) AS null_text, \
                CAST(NULL AS STRING) AS null_delimiter, \
                CAST(NULL AS INT) AS null_count",
    );
    let expressions = vec![
        alias(
            function(attribute("example_text"), attribute("dot"), int_literal(2)),
            "spark_example",
        ),
        alias(
            function(
                attribute("unicode_text"),
                attribute("unicode_delimiter"),
                int_literal(2),
            ),
            "unicode_positive",
        ),
        alias(
            function(
                attribute("unicode_text"),
                attribute("unicode_delimiter"),
                int_literal(-1),
            ),
            "unicode_negative_one",
        ),
        alias(
            function(
                attribute("unicode_text"),
                attribute("unicode_delimiter"),
                int_literal(-2),
            ),
            "unicode_negative_two",
        ),
        alias(
            function(attribute("slash_text"), attribute("slash"), int_literal(0)),
            "zero_count",
        ),
        alias(
            function(attribute("slash_text"), attribute("slash"), int_literal(9)),
            "count_beyond_delimiters",
        ),
        alias(
            function(
                attribute("mixed_case_text"),
                attribute("lowercase_delimiter"),
                int_literal(1),
            ),
            "case_sensitive_delimiter",
        ),
        alias(
            function(attribute("null_text"), attribute("slash"), int_literal(1)),
            "null_input",
        ),
        alias(
            function(
                attribute("slash_text"),
                attribute("null_delimiter"),
                int_literal(1),
            ),
            "null_delimiter",
        ),
        alias(
            function(
                attribute("slash_text"),
                attribute("slash"),
                attribute("null_count"),
            ),
            "null_count",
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
        .expect("Connect should resolve substring_index natively");

    let batch = &batches[0];
    let expected = [
        Some("www.apache"),
        Some("猫🍰東京"),
        Some("犬"),
        Some("東京🍰犬"),
        Some(""),
        Some("a/b/c"),
        Some("A.B.C"),
        None,
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Utf8);
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("substring_index should return STRING");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
