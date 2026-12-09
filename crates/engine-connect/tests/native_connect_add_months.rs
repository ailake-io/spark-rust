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

#[tokio::test]
async fn connect_add_months_coerces_literal_and_returns_spark_date() {
    let input = sql_relation(
        "SELECT DATE '2016-08-31' AS month_end, \
                DATE '2020-01-31' AS leap_month_end, \
                DATE '2021-03-31' AS subtract_month, \
                CAST(NULL AS DATE) AS null_date",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        alias(
                            function("add_months", vec![attribute("month_end"), int_literal(1)]),
                            "september_end",
                        ),
                        alias(
                            function(
                                "add_months",
                                vec![attribute("leap_month_end"), int_literal(1)],
                            ),
                            "february_end",
                        ),
                        alias(
                            function(
                                "add_months",
                                vec![attribute("subtract_month"), int_literal(-1)],
                            ),
                            "previous_february",
                        ),
                        alias(
                            function("add_months", vec![attribute("null_date"), int_literal(2)]),
                            "null_result",
                        ),
                    ],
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
        .expect("Connect add_months should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Date32);
            column.as_any().downcast_ref::<Date32Array>().unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 17_074); // 2016-09-30
    assert_eq!(values[1].value(0), 18_321); // 2020-02-29
    assert_eq!(values[2].value(0), 18_686); // 2021-02-28
    assert!(values[3].is_null(0));
}
