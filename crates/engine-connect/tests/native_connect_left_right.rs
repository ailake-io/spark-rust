use datafusion::arrow::array::{Array, StringArray, StringViewArray};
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

fn literal(value: proto::expression::literal::LiteralType) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(value),
            },
        )),
    }
}

fn function(name: &str, input: proto::Expression, length: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![input, length],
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

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!(
            "left/right should return STRING, got {:?}",
            array.data_type()
        );
    }
}

#[tokio::test]
async fn connect_left_right_cover_string_and_wide_lengths_and_nulls() {
    let input = sql_relation(
        "SELECT '你好abc' AS text, CAST(2 AS BIGINT) AS wide_length, CAST(NULL AS STRING) AS null_text, CAST(NULL AS INT) AS null_length",
    );
    let expressions = vec![
        alias(
            function(
                "left",
                attribute("text"),
                literal(proto::expression::literal::LiteralType::String("2".into())),
            ),
            "left_string_length",
        ),
        alias(
            function("right", attribute("text"), attribute("wide_length")),
            "right_bigint_length",
        ),
        alias(
            function(
                "left",
                attribute("null_text"),
                literal(proto::expression::literal::LiteralType::Integer(2)),
            ),
            "null_input",
        ),
        alias(
            function("right", attribute("text"), attribute("null_length")),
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
        .expect("Connect should resolve left/right using the native SQL providers");

    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0).as_ref(), 0), Some("你好"));
    assert_eq!(string_value(batch.column(1).as_ref(), 0), Some("bc"));
    assert_eq!(string_value(batch.column(2).as_ref(), 0), None);
    assert_eq!(string_value(batch.column(3).as_ref(), 0), None);
}
