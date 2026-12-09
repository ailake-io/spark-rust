use datafusion::arrow::array::{Array, BooleanArray, StringArray, StringViewArray};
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

fn named_function(
    name: &str,
    left: proto::Expression,
    right: proto::Expression,
) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![left, right],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn function(left: proto::Expression, right: proto::Expression) -> proto::Expression {
    named_function("startswith", left, right)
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
async fn connect_startswith_handles_string_binary_unicode_case_and_null() {
    let input = sql_relation(
        "SELECT 'apache spark' AS phrase, 'café' AS unicode_text, 'Spark' AS mixed_case, CAST('Spark SQL' AS BINARY) AS bytes, CAST('SQL' AS BINARY) AS binary_needle, CAST(NULL AS STRING) AS missing",
    );
    let expressions = vec![
        alias(
            function(attribute("phrase"), string_literal("apache")),
            "prefix",
        ),
        alias(
            function(attribute("unicode_text"), string_literal("ca")),
            "unicode",
        ),
        alias(
            function(string_literal("spark"), string_literal("")),
            "empty_prefix",
        ),
        alias(
            function(attribute("bytes"), string_literal("Spark")),
            "binary_prefix",
        ),
        alias(
            function(attribute("mixed_case"), string_literal("spark")),
            "case_sensitive",
        ),
        alias(
            function(attribute("missing"), string_literal("x")),
            "null_input",
        ),
        alias(
            function(string_literal("x"), attribute("missing")),
            "null_prefix",
        ),
        alias(
            named_function("contains", attribute("phrase"), string_literal("Spark")),
            "contains_case_sensitive",
        ),
        alias(
            named_function("contains", attribute("bytes"), attribute("binary_needle")),
            "contains_binary",
        ),
        alias(
            named_function("endswith", attribute("phrase"), string_literal("Spark")),
            "endswith_case_sensitive",
        ),
        alias(
            named_function("endswith", attribute("bytes"), attribute("binary_needle")),
            "endswith_binary",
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
        .expect("Connect should resolve startswith to the native SQL provider");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("startswith should return BOOLEAN")
        })
        .collect::<Vec<_>>();
    assert!(values[0].value(0));
    assert!(values[1].value(0));
    assert!(values[2].value(0));
    assert!(values[3].value(0));
    assert!(!values[4].value(0));
    assert!(values[5].is_null(0));
    assert!(values[6].is_null(0));
    assert!(!values[7].value(0));
    assert!(values[8].value(0));
    assert!(!values[9].value(0));
    assert!(values[10].value(0));
}

#[tokio::test]
async fn connect_left_right_use_spark_negative_and_unicode_semantics() {
    let expressions = vec![
        alias(
            named_function("left", attribute("text"), integer_literal(2)),
            "left_value",
        ),
        alias(
            named_function("right", attribute("text"), integer_literal(-1)),
            "right_negative",
        ),
    ];
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation("SELECT '你好abc' AS text"))),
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
        .expect("Connect should call native Spark left/right providers");

    for (index, expected) in ["你好", ""].into_iter().enumerate() {
        let array = batches[0].column(index);
        let value = if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
            values.value(0)
        } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
            values.value(0)
        } else {
            panic!(
                "left/right should return STRING, got {:?}",
                array.data_type()
            );
        };
        assert_eq!(value, expected);
    }
}
