use datafusion::arrow::array::{Array, Time64MicrosecondArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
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
async fn connect_try_arithmetic_supports_timestamp_intervals() {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.session.timeZone", "UTC")
        .expect("set session timezone");
    let input = sql_relation(
        "SELECT TIMESTAMP '2024-01-31 23:30:00' AS ts, \
                TIMESTAMP '2024-03-31 23:30:00' AS march_ts, \
                spark_interval_year_month(1) AS one_month, \
                spark_interval_day_time(86400000) AS one_day, \
                INTERVAL '1' MONTH AS calendar_month",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("try_add", "ts", "one_month"), "add_month"),
            alias(function("try_add", "one_month", "ts"), "reversed_add_month"),
            alias(
                function("try_subtract", "march_ts", "one_month"),
                "subtract_month",
            ),
            alias(function("try_add", "ts", "one_day"), "add_day"),
            alias(
                function("try_add", "ts", "calendar_month"),
                "add_calendar_interval",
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
        .expect("Connect should resolve timestamp try arithmetic natively");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        // The session timezone is UTC (set above), so TIMESTAMP literals
        // resolve to LTZ and try arithmetic preserves the input type.
        assert_eq!(
            field.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("timestamp arithmetic should preserve its type")
        })
        .collect::<Vec<_>>();
    assert_eq!(columns[0].value(0), 1_709_249_400_000_000); // 2024-02-29 23:30 UTC
    assert_eq!(columns[1].value(0), 1_709_249_400_000_000);
    assert_eq!(columns[2].value(0), 1_709_249_400_000_000);
    assert_eq!(columns[3].value(0), 1_706_830_200_000_000); // 2024-02-01 23:30 UTC
    assert_eq!(columns[4].value(0), 1_709_249_400_000_000);
}

#[tokio::test]
async fn connect_try_add_and_subtract_support_time_intervals() {
    let session = ConnectSession::new();
    let input = sql_relation(
        "SELECT TIME '09:00:00' AS morning, TIME '23:00:00' AS night, \
                INTERVAL '1' HOUR AS one_hour, INTERVAL '2' HOUR AS two_hours",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("try_add", "morning", "one_hour"), "added"),
            alias(
                function("try_subtract", "morning", "one_hour"),
                "subtracted",
            ),
            alias(function("try_add", "night", "two_hours"), "overflowed"),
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
        .expect("Connect should resolve TIME try arithmetic natively");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(
            field.data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
    }
    let added = batch
        .column(0)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .expect("TIME addition should preserve TIME type");
    let subtracted = batch
        .column(1)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .expect("TIME subtraction should preserve TIME type");
    assert_eq!(added.value(0), 36_000_000_000);
    assert_eq!(subtracted.value(0), 28_800_000_000);
    assert!(batch.column(2).is_null(0));
}
