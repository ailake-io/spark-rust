use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn date(year: i32, month: u32, day: u32) -> i32 {
    let year = year - i32::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let adjusted_month = month as i32 + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + day as i32 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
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

fn null_string_literal() -> proto::Expression {
    let string_type = proto::DataType {
        kind: Some(proto::data_type::Kind::String(proto::data_type::String {
            type_variation_reference: 0,
            collation: String::new(),
        })),
    };
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: Some(string_type.clone()),
                literal_type: Some(proto::expression::literal::LiteralType::Null(string_type)),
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
async fn connect_calendar_day_functions_match_spark_date_semantics() {
    let input = sql_relation(
        "SELECT DATE '2023-01-01' AS january, \
                DATE '2024-02-01' AS leap_february, \
                DATE '2023-12-31' AS year_end, \
                DATE '2024-02-28' AS leap_eve, \
                DATE '2024-02-29' AS leap_day, \
                DATE '1969-12-31' AS pre_epoch, \
                CAST(NULL AS DATE) AS null_date",
    );
    let expressions = vec![
        alias(
            function("last_day", vec![attribute("january")]),
            "january_end",
        ),
        alias(
            function("last_day", vec![attribute("leap_february")]),
            "leap_month_end",
        ),
        alias(
            function("last_day", vec![attribute("null_date")]),
            "null_last_day",
        ),
        alias(
            function(
                "next_day",
                vec![attribute("year_end"), string_literal("sun")],
            ),
            "next_sunday",
        ),
        alias(
            function(
                "next_day",
                vec![attribute("year_end"), string_literal("mOnDaY")],
            ),
            "next_monday",
        ),
        alias(
            function(
                "next_day",
                vec![attribute("leap_eve"), string_literal("THU")],
            ),
            "leap_day",
        ),
        alias(
            function(
                "next_day",
                vec![attribute("leap_day"), string_literal("fri")],
            ),
            "after_leap_day",
        ),
        alias(
            function(
                "next_day",
                vec![attribute("null_date"), string_literal("MON")],
            ),
            "null_next_day",
        ),
        alias(
            function(
                "trunc",
                vec![attribute("leap_day"), string_literal("MONTH")],
            ),
            "leap_month_start",
        ),
        alias(
            function("trunc", vec![attribute("year_end"), string_literal("YEAR")]),
            "year_start",
        ),
        alias(
            function(
                "trunc",
                vec![attribute("pre_epoch"), string_literal("yyyy")],
            ),
            "pre_epoch_year_start",
        ),
        alias(
            function("trunc", vec![attribute("leap_day"), string_literal("mm")]),
            "month_alias",
        ),
        alias(
            function(
                "trunc",
                vec![attribute("null_date"), string_literal("MONTH")],
            ),
            "null_trunc_date",
        ),
        alias(
            function("trunc", vec![attribute("leap_day"), null_string_literal()]),
            "null_trunc_format",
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
        .expect("Connect should execute calendar date functions natively");

    let batch = &batches[0];
    let expected = [
        Some(date(2023, 1, 31)),
        Some(date(2024, 2, 29)),
        None,
        Some(date(2024, 1, 7)),
        Some(date(2024, 1, 1)),
        Some(date(2024, 2, 29)),
        Some(date(2024, 3, 1)),
        None,
        Some(date(2024, 2, 1)),
        Some(date(2023, 1, 1)),
        Some(date(1969, 1, 1)),
        Some(date(2024, 2, 1)),
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Date32);
        let values = column
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("calendar date functions should return DATE");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
