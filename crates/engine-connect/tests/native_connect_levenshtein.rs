use datafusion::arrow::array::{Array, Int32Array};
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
                function_name: "levenshtein".to_owned(),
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

fn int_value(array: &dyn Array, row: usize) -> Option<i32> {
    let values = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("levenshtein should return INT");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn connect_levenshtein_matches_spark_unicode_threshold_and_null_semantics() {
    let input = sql_relation(
        "SELECT 'kitten' AS left_text, 'sitting' AS right_text, \
                '😀a' AS emoji_text, '😀' AS emoji_prefix, \
                'café' AS accented_text, 'cafe' AS unaccented_text, \
                'same' AS same_text, CAST(NULL AS INT) AS null_threshold, \
                CAST(NULL AS STRING) AS null_text, 'a' AS one_char",
    );
    let expressions = vec![
        alias(
            function(vec![attribute("left_text"), attribute("right_text")]),
            "default_threshold",
        ),
        alias(
            function(vec![
                attribute("left_text"),
                attribute("right_text"),
                int_literal(3),
            ]),
            "at_threshold",
        ),
        alias(
            function(vec![
                attribute("left_text"),
                attribute("right_text"),
                int_literal(2),
            ]),
            "beyond_threshold",
        ),
        alias(
            function(vec![attribute("emoji_text"), attribute("emoji_prefix")]),
            "supplementary_unicode",
        ),
        alias(
            function(vec![
                attribute("accented_text"),
                attribute("unaccented_text"),
            ]),
            "accented_unicode",
        ),
        alias(
            function(vec![
                attribute("same_text"),
                attribute("same_text"),
                attribute("null_threshold"),
            ]),
            "null_threshold",
        ),
        alias(
            function(vec![attribute("null_text"), attribute("one_char")]),
            "null_left",
        ),
        alias(
            function(vec![attribute("one_char"), attribute("null_text")]),
            "null_right",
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
        .expect("Connect should resolve levenshtein through the native Rust provider");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 8);
    let expected = [
        Some(3),
        Some(3),
        Some(-1),
        Some(1),
        Some(1),
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Int32);
        assert_eq!(int_value(column.as_ref(), 0), expected);
    }
}
