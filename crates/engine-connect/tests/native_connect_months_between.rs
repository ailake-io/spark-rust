use datafusion::arrow::array::{Array, Float64Array};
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

fn boolean_literal(value: bool) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(value)),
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
async fn connect_months_between_matches_spark_rounding_direction_and_nulls() {
    let input = sql_relation(
        "SELECT \
            TIMESTAMP '1997-02-28 10:30:00' AS first_date, \
            TIMESTAMP '1996-10-30 00:00:00' AS second_date, \
            TIMESTAMP '1996-09-30 00:00:00' AS month_end_date, \
            CAST(NULL AS TIMESTAMP) AS null_date",
    );
    let first = attribute("first_date");
    let second = attribute("second_date");
    let expressions = vec![
        alias(
            function("months_between", vec![first.clone(), second.clone()]),
            "rounded_default",
        ),
        alias(
            function(
                "months_between",
                vec![first.clone(), second.clone(), boolean_literal(false)],
            ),
            "unrounded",
        ),
        alias(
            function("months_between", vec![second.clone(), first.clone()]),
            "reversed",
        ),
        alias(
            function(
                "months_between",
                vec![first.clone(), attribute("month_end_date")],
            ),
            "both_month_ends",
        ),
        alias(
            function("months_between", vec![attribute("null_date"), second]),
            "null_input",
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
        .expect("Connect should resolve months_between natively");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Float64);
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("months_between should return DOUBLE")
        })
        .collect::<Vec<_>>();
    let expected = [
        Some(3.94959677),
        Some(3.9495967741935485),
        Some(-3.94959677),
        Some(5.0),
        None,
    ];
    for (column, expected) in values.iter().zip(expected) {
        if let Some(expected) = expected {
            assert!(!column.is_null(0));
            assert!((column.value(0) - expected).abs() <= 1e-12);
        } else {
            assert!(column.is_null(0));
        }
    }
}
