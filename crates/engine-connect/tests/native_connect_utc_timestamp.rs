use datafusion::arrow::array::{
    Array, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_connect::{ConnectSession, proto};

fn timestamp_micros(column: &dyn Array) -> i64 {
    match column.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            column
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .expect("timestamp seconds")
                .value(0)
                * 1_000_000
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            column
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("timestamp milliseconds")
                .value(0)
                * 1_000
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => column
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("timestamp microseconds")
            .value(0),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            column
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("timestamp nanoseconds")
                .value(0)
                / 1_000
        }
        other => panic!("expected timestamp output, got {other:?}"),
    }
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

fn function(name: &str, timestamp: &str, zone: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(timestamp), attribute(zone)],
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

fn project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    }
}

#[tokio::test]
async fn connect_utc_timestamp_converters_cover_zones_dst_and_nulls() {
    let input = sql_relation(
        "SELECT \
            TIMESTAMP '2021-01-15 12:00:00' AS jan, \
            TIMESTAMP '2021-07-15 12:00:00' AS jul, \
            TIMESTAMP '2021-03-14 09:59:59' AS before_gap, \
            TIMESTAMP '2021-03-14 10:00:00' AS after_gap, \
            TIMESTAMP '2021-11-07 01:30:00' AS overlap, \
            TIMESTAMP '2021-03-14 02:30:00' AS gap, \
            CAST(NULL AS TIMESTAMP) AS null_time, \
            'Asia/Tokyo' AS tokyo, 'America/Los_Angeles' AS los_angeles",
    );
    let calls = [
        ("from_utc_timestamp", "jan", "tokyo"),
        ("from_utc_timestamp", "jan", "los_angeles"),
        ("from_utc_timestamp", "jul", "los_angeles"),
        ("from_utc_timestamp", "before_gap", "los_angeles"),
        ("from_utc_timestamp", "after_gap", "los_angeles"),
        ("to_utc_timestamp", "jan", "los_angeles"),
        ("to_utc_timestamp", "jul", "los_angeles"),
        ("to_utc_timestamp", "overlap", "los_angeles"),
        ("to_utc_timestamp", "gap", "los_angeles"),
        ("from_utc_timestamp", "null_time", "tokyo"),
        ("to_utc_timestamp", "null_time", "los_angeles"),
    ];
    let expressions = calls
        .iter()
        .enumerate()
        .map(|(index, (name, timestamp, zone))| {
            alias(
                function(name, timestamp, zone),
                &format!("converted_{index}"),
            )
        })
        .collect();
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.session.timeZone", "UTC")
        .expect("set session timezone to UTC");
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve Spark UTC timestamp conversions");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 11);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::Timestamp(_, _)));
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| timestamp_micros(column.as_ref()))
        .collect::<Vec<_>>();
    assert_eq!(values[0], 1_610_712_000_000_000 + 9 * 3_600_000_000);
    assert_eq!(values[1], 1_610_712_000_000_000 - 8 * 3_600_000_000);
    assert_eq!(values[2], 1_626_350_400_000_000 - 7 * 3_600_000_000);
    assert_eq!(values[3], 1_615_715_999_000_000 - 8 * 3_600_000_000);
    assert_eq!(values[4], 1_615_716_000_000_000 - 7 * 3_600_000_000);
    assert_eq!(values[5], 1_610_712_000_000_000 + 8 * 3_600_000_000);
    assert_eq!(values[6], 1_626_350_400_000_000 + 7 * 3_600_000_000);
    assert_eq!(values[7], 1_636_248_600_000_000 + 7 * 3_600_000_000);
    assert_eq!(values[8], 1_615_689_000_000_000 + 8 * 3_600_000_000);
    assert!(batch.column(9).is_null(0));
    assert!(batch.column(10).is_null(0));
}
