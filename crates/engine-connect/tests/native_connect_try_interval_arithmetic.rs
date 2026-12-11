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
                INTERVAL '1' MONTH AS one_month, CAST(2 AS INT) AS divisor, \
                spark_interval_year_month(2) AS year_month, \
                spark_interval_year_month(1) AS one_year_month, \
                spark_interval_day_time(172800000) AS day_time, \
                spark_interval_day_time(86400000) AS one_day_time, \
                spark_interval_year_month(2147483647) AS max_year_month, \
                spark_interval_year_month(CAST(NULL AS INT)) AS null_year_month",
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
            alias(
                function("try_subtract", "month_interval", "one_month"),
                "subtracted",
            ),
            alias(
                function("try_divide", "year_month", "divisor"),
                "divided_ym",
            ),
            alias(
                function("try_add", "year_month", "one_year_month"),
                "added_ym",
            ),
            alias(
                function("try_multiply", "year_month", "divisor"),
                "multiplied_ym",
            ),
            alias(
                function("try_subtract", "year_month", "one_year_month"),
                "subtracted_ym",
            ),
            alias(
                function("try_divide", "day_time", "divisor"),
                "divided_day_time",
            ),
            alias(
                function("try_add", "day_time", "one_day_time"),
                "added_day_time",
            ),
            alias(
                function("try_subtract", "day_time", "one_day_time"),
                "subtracted_day_time",
            ),
            alias(
                function("try_multiply", "day_time", "divisor"),
                "multiplied_day_time",
            ),
            alias(
                function("try_multiply", "max_year_month", "divisor"),
                "overflowed_ym",
            ),
            alias(
                function("try_add", "year_month", "null_year_month"),
                "null_result",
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
    // try_divide on a generic month interval widens to INTERVAL YEAR TO
    // MONTH in Spark; add/subtract/multiply keep the generic interval type.
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth)
    );
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
            .expect("divided month interval should be year-month")
            .value(0),
        1
    );
    let calendar_interval_type =
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano);
    for column in batch.columns().iter().skip(1).take(3) {
        assert_eq!(column.data_type(), &calendar_interval_type);
    }
    let values = batch
        .columns()
        .iter()
        .skip(1)
        .take(3)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<IntervalMonthDayNanoArray>()
                .expect("Connect interval results should retain MonthDayNano")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(values[0].value(0)),
        (3, 0, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(values[1].value(0)),
        (4, 0, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(values[2].value(0)),
        (1, 0, 0)
    );

    let year_month = batch
        .column(4)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
        .expect("year-month try arithmetic should preserve its interval type");
    let added_year_month = batch
        .column(5)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
        .expect("year-month addition should preserve its interval type");
    let multiplied_year_month = batch
        .column(6)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
        .expect("year-month multiplication should preserve its interval type");
    let subtracted_year_month = batch
        .column(7)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
        .expect("year-month subtraction should preserve its interval type");
    assert_eq!(year_month.value(0), 1);
    assert_eq!(added_year_month.value(0), 3);
    assert_eq!(multiplied_year_month.value(0), 4);
    assert_eq!(subtracted_year_month.value(0), 1);

    let divided_day_time = batch
        .column(8)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalDayTimeArray>()
        .expect("day-time division should preserve its interval type");
    let added_day_time = batch
        .column(9)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalDayTimeArray>()
        .expect("day-time addition should preserve its interval type");
    let subtracted_day_time = batch
        .column(10)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalDayTimeArray>()
        .expect("day-time subtraction should preserve its interval type");
    let multiplied_day_time = batch
        .column(11)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalDayTimeArray>()
        .expect("day-time multiplication should preserve its interval type");
    assert_eq!(
        datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(divided_day_time.value(0)),
        (1, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(added_day_time.value(0)),
        (3, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(subtracted_day_time.value(0)),
        (1, 0)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(multiplied_day_time.value(0)),
        (4, 0)
    );
    assert!(batch.column(12).is_null(0), "overflow should become NULL");
    assert!(
        batch.column(13).is_null(0),
        "NULL operands should propagate"
    );
}
