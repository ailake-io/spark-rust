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

fn unary_function(name: &str, argument: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(argument)],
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
async fn connect_try_add_and_subtract_support_date_days_and_intervals() {
    let session = ConnectSession::new();
    let input = sql_relation(
        "SELECT DATE '2024-01-31' AS d, CAST(1 AS TINYINT) AS one_day, \
                CAST(2 AS SMALLINT) AS two_days, CAST(NULL AS INT) AS null_days, \
                date_from_unix_date(2147483647) AS max_date, \
                spark_interval_year_month(1) AS one_month, \
                spark_interval_year_month(CAST(NULL AS INT)) AS null_month, \
                spark_interval_day_time(86400000) AS one_day_interval, \
                spark_interval_day_time(1) AS subday_interval, \
                INTERVAL '1' MONTH AS calendar_month",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("try_add", "d", "one_day"), "added"),
            alias(function("try_add", "two_days", "d"), "reversed_add"),
            alias(function("try_subtract", "d", "two_days"), "subtracted"),
            alias(function("try_add", "d", "null_days"), "null_days"),
            alias(function("try_add", "max_date", "one_day"), "overflowed"),
            alias(function("try_add", "d", "one_month"), "added_month"),
            alias(function("try_add", "one_month", "d"), "reversed_add_month"),
            alias(
                function("try_subtract", "d", "one_month"),
                "subtracted_month",
            ),
            alias(function("try_add", "d", "null_month"), "null_month"),
            alias(
                function("try_add", "max_date", "one_month"),
                "month_overflow",
            ),
            alias(
                function("try_add", "d", "calendar_month"),
                "calendar_added_month",
            ),
            alias(
                function("try_subtract", "d", "calendar_month"),
                "calendar_subtracted_month",
            ),
            alias(
                function("try_add", "d", "one_day_interval"),
                "added_day_time_day",
            ),
            alias(
                function("try_subtract", "d", "one_day_interval"),
                "subtracted_day_time_day",
            ),
            alias(
                function("try_add", "d", "subday_interval"),
                "subday_interval",
            ),
        ],
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve date try_add/try_subtract natively");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Date32);
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("date arithmetic should return DATE")
        })
        .collect::<Vec<_>>();
    assert_eq!(columns[0].value(0), 19754);
    assert_eq!(columns[1].value(0), 19755);
    assert_eq!(columns[2].value(0), 19751);
    assert!(columns[3].is_null(0));
    assert!(columns[4].is_null(0));
    assert_eq!(columns[5].value(0), 19782);
    assert_eq!(columns[6].value(0), 19782);
    assert_eq!(columns[7].value(0), 19722);
    assert!(columns[8].is_null(0));
    assert!(columns[9].is_null(0));
    assert_eq!(columns[10].value(0), 19782);
    assert_eq!(columns[11].value(0), 19722);
    assert_eq!(columns[12].value(0), 19754);
    assert_eq!(columns[13].value(0), 19752);
    assert!(columns[14].is_null(0));
}

#[tokio::test]
async fn connect_date_add_and_date_sub_accept_string_dates() {
    let session = ConnectSession::new();
    let input = sql_relation("SELECT '2016-07-30' AS d, 1 AS n, '2009-01-12' AS month_day");
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("date_add", "d", "n"), "added"),
            alias(function("dateadd", "d", "n"), "added_alias"),
            alias(function("date_sub", "d", "n"), "subtracted"),
            alias(unary_function("last_day", "month_day"), "month_end"),
        ],
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect DATE arithmetic should cast STRING inputs");

    let batch = &batches[0];
    let dates = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("date arithmetic should return DATE")
        })
        .collect::<Vec<_>>();
    assert_eq!(dates[0].value(0), 17013);
    assert_eq!(dates[1].value(0), 17013);
    assert_eq!(dates[2].value(0), 17011);
    assert_eq!(dates[3].value(0), 14275);
}
