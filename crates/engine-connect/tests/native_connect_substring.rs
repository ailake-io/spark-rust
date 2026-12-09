use datafusion::arrow::array::{Array, BinaryArray, StringArray, StringViewArray};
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

fn integer_literal(value: i32) -> proto::Expression {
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

fn function(name: &str, args: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: args,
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

fn string_value(array: &dyn Array) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(0)).then(|| values.value(0))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(0)).then(|| values.value(0))
    } else {
        panic!(
            "substring should return STRING, got {:?}",
            array.data_type()
        );
    }
}

#[tokio::test]
async fn connect_substring_and_substr_cover_binary_positions_and_nulls() {
    let input = sql_relation(
        "SELECT 'A🙂éZ' AS text, CAST('a🙂z' AS BINARY) AS bytes, \
         CAST(NULL AS STRING) AS null_text, CAST(NULL AS INT) AS null_position, \
         CAST(NULL AS INT) AS null_length, 'abcdef' AS ascii_text",
    );
    let expressions = vec![
        alias(
            function(
                "substring",
                vec![attribute("text"), integer_literal(2), integer_literal(3)],
            ),
            "positive_position",
        ),
        alias(
            function(
                "substring",
                vec![attribute("text"), integer_literal(0), integer_literal(2)],
            ),
            "zero_position",
        ),
        alias(
            function(
                "substr",
                vec![attribute("text"), integer_literal(-3), integer_literal(3)],
            ),
            "negative_position",
        ),
        alias(
            function(
                "substring",
                vec![
                    attribute("null_text"),
                    integer_literal(1),
                    integer_literal(2),
                ],
            ),
            "null_input",
        ),
        alias(
            function(
                "substr",
                vec![
                    attribute("text"),
                    attribute("null_position"),
                    integer_literal(2),
                ],
            ),
            "null_position",
        ),
        alias(
            function(
                "substring",
                vec![
                    attribute("text"),
                    integer_literal(1),
                    attribute("null_length"),
                ],
            ),
            "null_length",
        ),
        alias(
            function(
                "substring",
                vec![
                    attribute("ascii_text"),
                    integer_literal(3),
                    integer_literal(0),
                ],
            ),
            "zero_length",
        ),
        alias(
            function(
                "substr",
                vec![
                    attribute("ascii_text"),
                    integer_literal(3),
                    integer_literal(-2),
                ],
            ),
            "negative_length",
        ),
        alias(
            function(
                "substring",
                vec![
                    attribute("ascii_text"),
                    integer_literal(12),
                    integer_literal(3),
                ],
            ),
            "position_past_end",
        ),
        alias(
            function(
                "substr",
                vec![attribute("bytes"), integer_literal(-3), integer_literal(2)],
            ),
            "binary_negative_position",
        ),
        alias(
            function(
                "substring",
                vec![attribute("bytes"), integer_literal(0), integer_literal(2)],
            ),
            "binary_zero_position",
        ),
    ];
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions,
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve substring/substr as native functions");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Utf8
    );
    assert_eq!(string_value(batch.column(0).as_ref()), Some("🙂é"));
    assert_eq!(string_value(batch.column(1).as_ref()), Some("A🙂"));
    assert_eq!(string_value(batch.column(2).as_ref()), Some("éZ"));
    assert_eq!(string_value(batch.column(3).as_ref()), None);
    assert_eq!(string_value(batch.column(4).as_ref()), None);
    assert_eq!(string_value(batch.column(5).as_ref()), None);
    assert_eq!(string_value(batch.column(6).as_ref()), Some(""));
    assert_eq!(string_value(batch.column(7).as_ref()), Some(""));
    assert_eq!(string_value(batch.column(8).as_ref()), Some(""));
    assert_eq!(
        batch.column(9).data_type(),
        &datafusion::arrow::datatypes::DataType::Binary
    );
    assert_eq!(
        batch.column(10).data_type(),
        &datafusion::arrow::datatypes::DataType::Binary
    );
    let binary_negative = batch
        .column(9)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("substring over BINARY should return BINARY");
    assert_eq!(binary_negative.value(0), &[0x99, 0x82]);
    let binary_zero = batch
        .column(10)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("substring over BINARY should return BINARY");
    assert_eq!(binary_zero.value(0), &[b'a', 0xf0]);
}
