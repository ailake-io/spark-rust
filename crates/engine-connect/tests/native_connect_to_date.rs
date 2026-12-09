use datafusion::arrow::array::{Array, Date32Array};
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

#[tokio::test]
async fn connect_to_date_uses_native_sql_udf_for_default_explicit_and_two_digit_years() {
    let input = sql_relation(
        "SELECT '2009-07-30 04:17:52' AS default_text, \
                '2016/12/31' AS explicit_text, \
                '69-01-02' AS year_69_text, \
                '68-01-02' AS year_68_text, \
                CAST(NULL AS STRING) AS null_text",
    );
    let expressions = vec![
        alias(
            function("to_date", vec![attribute("default_text")]),
            "default_date",
        ),
        alias(
            function(
                "to_date",
                vec![
                    attribute("explicit_text"),
                    proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::Literal(
                            proto::expression::Literal {
                                data_type: None,
                                literal_type: Some(
                                    proto::expression::literal::LiteralType::String(
                                        "yyyy/MM/dd".to_owned(),
                                    ),
                                ),
                            },
                        )),
                    },
                ],
            ),
            "explicit_date",
        ),
        alias(
            function(
                "to_date",
                vec![
                    attribute("year_69_text"),
                    proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::Literal(
                            proto::expression::Literal {
                                data_type: None,
                                literal_type: Some(
                                    proto::expression::literal::LiteralType::String(
                                        "yy-MM-dd".to_owned(),
                                    ),
                                ),
                            },
                        )),
                    },
                ],
            ),
            "year_69",
        ),
        alias(
            function(
                "to_date",
                vec![
                    attribute("year_68_text"),
                    proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::Literal(
                            proto::expression::Literal {
                                data_type: None,
                                literal_type: Some(
                                    proto::expression::literal::LiteralType::String(
                                        "yy-MM-dd".to_owned(),
                                    ),
                                ),
                            },
                        )),
                    },
                ],
            ),
            "year_68",
        ),
        alias(
            function("to_date", vec![attribute("null_text")]),
            "null_date",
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
        .expect("Connect should resolve to_date through the native Rust function registry");
    let batch = &batches[0];
    let expected = [
        Some(14_455), // 2009-07-30
        Some(17_166), // 2016-12-31
        Some(36_161), // 2069-01-02
        Some(35_795), // 2068-01-02
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Date32);
        let date = column
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("to_date must return DATE on the Connect server");
        assert_eq!((!date.is_null(0)).then(|| date.value(0)), expected);
    }
}
