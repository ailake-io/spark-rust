use datafusion::arrow::array::{Array, IntervalMonthDayNanoArray};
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

fn function(name: &str, left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(left), attribute(right)],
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
async fn connect_try_arithmetic_supports_calendar_intervals_natively() {
    let input = sql_relation(
        "SELECT INTERVAL '2' MONTH AS month_interval, \
                INTERVAL '1' MONTH AS one_month, CAST(2 AS INT) AS divisor",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(
                function("try_divide", "month_interval", "divisor"),
                "divided",
            ),
            alias(function("try_add", "month_interval", "one_month"), "added"),
            alias(
                function("try_multiply", "month_interval", "divisor"),
                "multiplied",
            ),
        ],
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve interval try arithmetic natively");

    let batch = &batches[0];
    let expected_type =
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &expected_type);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<IntervalMonthDayNanoArray>()
                .expect("Connect interval results should retain MonthDayNano")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(values[0].value(0)),
        (1, 0, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(values[1].value(0)),
        (3, 0, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(values[2].value(0)),
        (4, 0, 0)
    );
}
