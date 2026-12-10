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

fn function(name: &str, date: &str, days: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(date), days],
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
async fn connect_date_add_sub_and_dateadd_match_spark_date_semantics() {
    let input = sql_relation(
        "SELECT DATE '2023-12-31' AS year_end, \
                DATE '2024-01-01' AS new_year, \
                DATE '2024-02-28' AS leap_eve, \
                DATE '2024-03-01' AS after_leap, \
                CAST(NULL AS DATE) AS null_date, \
                CAST(NULL AS INT) AS null_days",
    );
    let expressions = vec![
        alias(
            function("date_add", "year_end", int_literal(1)),
            "date_add_crosses_year",
        ),
        alias(
            function("date_sub", "new_year", int_literal(1)),
            "date_sub_crosses_year",
        ),
        alias(
            function("dateadd", "year_end", int_literal(1)),
            "dateadd_alias",
        ),
        alias(
            function("date_add", "new_year", int_literal(-1)),
            "date_add_negative_days",
        ),
        alias(
            function("date_sub", "year_end", int_literal(-1)),
            "date_sub_negative_days",
        ),
        alias(
            function("date_add", "leap_eve", int_literal(1)),
            "date_add_into_leap_day",
        ),
        alias(
            function("date_sub", "after_leap", int_literal(1)),
            "date_sub_into_leap_day",
        ),
        alias(
            function("date_add", "year_end", int_literal(0)),
            "date_add_zero_days",
        ),
        alias(
            function("date_add", "null_date", int_literal(1)),
            "null_date",
        ),
        alias(
            function("date_sub", "year_end", attribute("null_days")),
            "null_days",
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
        .expect("Connect should resolve date_add, date_sub, and dateadd natively");

    let batch = &batches[0];
    let expected = [
        Some(19_723), // 2024-01-01
        Some(19_722), // 2023-12-31
        Some(19_723), // 2024-01-01
        Some(19_722), // 2023-12-31
        Some(19_723), // 2024-01-01
        Some(19_782), // 2024-02-29
        Some(19_782), // 2024-02-29
        Some(19_722), // unchanged
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Date32);
        let values = column
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date_add/date_sub should return DATE");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
