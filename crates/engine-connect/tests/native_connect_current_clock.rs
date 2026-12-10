use datafusion::arrow::array::{
    Array, Date32Array, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_connect::{ConnectSession, proto};
use engine_sql::{NativeSession, SparkSessionOptions};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn function(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![],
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
async fn connect_current_date_and_timestamp_are_typed_and_stable_within_query() {
    let session =
        ConnectSession::from_native_session(NativeSession::with_options(SparkSessionOptions {
            time_zone: Some("Asia/Tokyo".into()),
            ..SparkSessionOptions::default()
        }));
    let input = sql_relation("SELECT * FROM VALUES (1), (2), (3) AS t(id)");
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions: vec![
                    alias(function("current_date"), "date_a"),
                    alias(function("current_date"), "date_b"),
                    alias(function("current_timestamp"), "timestamp_a"),
                    alias(function("current_timestamp"), "timestamp_b"),
                ],
            },
        ))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve current clock functions");

    for batch in &batches {
        assert_eq!(batch.column(0).data_type(), &DataType::Date32);
        assert_eq!(batch.column(1).data_type(), &DataType::Date32);
        let expected_timestamp_type =
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Tokyo".into()));
        assert_eq!(batch.column(2).data_type(), &expected_timestamp_type);
        assert_eq!(batch.column(3).data_type(), &expected_timestamp_type);

        let date_a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("current_date should return DATE");
        let date_b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("repeated current_date should return DATE");
        let timestamp_a = batch
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("current_timestamp should return a microsecond TIMESTAMP");
        let timestamp_b = batch
            .column(3)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("repeated current_timestamp should return a microsecond TIMESTAMP");
        for row in 0..batch.num_rows() {
            assert_eq!(date_a.value(row), date_b.value(row));
            assert_eq!(timestamp_a.value(row), timestamp_b.value(row));
            if row > 0 {
                assert_eq!(date_a.value(row), date_a.value(0));
                assert_eq!(timestamp_a.value(row), timestamp_a.value(0));
            }
        }
    }
}

#[tokio::test]
async fn connect_clock_aliases_use_session_timezone_and_are_stable_within_query() {
    let session =
        ConnectSession::from_native_session(NativeSession::with_options(SparkSessionOptions {
            time_zone: Some("Asia/Tokyo".into()),
            ..SparkSessionOptions::default()
        }));
    let input = sql_relation("SELECT * FROM VALUES (1), (2), (3) AS t(id)");
    let names = [
        "current_time",
        "localtime",
        "current_time",
        "localtime",
        "localtimestamp",
        "localtimestamp",
        "now",
        "now",
        "current_timestamp",
        "curdate",
        "curdate",
        "current_date",
        "current_timezone",
        "current_timezone",
    ];
    let expressions = names
        .iter()
        .enumerate()
        .map(|(index, name)| alias(function(name), &format!("clock_{index}")))
        .collect();
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions,
            },
        ))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve native clock aliases");

    for batch in &batches {
        assert_eq!(batch.num_columns(), 14);
        for index in 0..4 {
            assert_eq!(
                batch.column(index).data_type(),
                &DataType::Time64(TimeUnit::Microsecond)
            );
        }
        assert_eq!(
            batch.column(4).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            batch.column(5).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        let expected_ltz = DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Tokyo".into()));
        assert_eq!(batch.column(6).data_type(), &expected_ltz);
        assert_eq!(batch.column(7).data_type(), &expected_ltz);
        assert_eq!(batch.column(8).data_type(), &expected_ltz);
        for index in [9, 10, 11] {
            assert_eq!(batch.column(index).data_type(), &DataType::Date32);
        }
        assert_eq!(batch.column(12).data_type(), &DataType::Utf8);
        assert_eq!(batch.column(13).data_type(), &DataType::Utf8);

        let current_time_a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let localtime_a = batch
            .column(1)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let current_time_b = batch
            .column(2)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let localtime_b = batch
            .column(3)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let localtimestamp_a = batch
            .column(4)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let localtimestamp_b = batch
            .column(5)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let now_a = batch
            .column(6)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let now_b = batch
            .column(7)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let current_timestamp = batch
            .column(8)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let curdate_a = batch
            .column(9)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let curdate_b = batch
            .column(10)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let current_date = batch
            .column(11)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let timezone_a = batch
            .column(12)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let timezone_b = batch
            .column(13)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for row in 0..batch.num_rows() {
            assert_eq!(current_time_a.value(row), current_time_b.value(row));
            assert_eq!(current_time_a.value(row), localtime_a.value(row));
            assert_eq!(current_time_a.value(row), localtime_b.value(row));
            assert_eq!(localtimestamp_a.value(row), localtimestamp_b.value(row));
            assert_eq!(now_a.value(row), now_b.value(row));
            assert_eq!(now_a.value(row), current_timestamp.value(row));
            assert_eq!(curdate_a.value(row), curdate_b.value(row));
            assert_eq!(curdate_a.value(row), current_date.value(row));
            assert_eq!(timezone_a.value(row), "Asia/Tokyo");
            assert_eq!(timezone_a.value(row), timezone_b.value(row));
            assert_eq!(
                localtimestamp_a.value(row) - now_a.value(row),
                9 * 60 * 60 * 1_000_000,
                "localtimestamp should use the fixed Asia/Tokyo wall clock"
            );
            assert_eq!(
                current_time_a.value(row),
                localtimestamp_a.value(row).rem_euclid(86_400_000_000),
                "current_time and localtimestamp should share the local time of day"
            );
            if row > 0 {
                assert_eq!(current_time_a.value(row), current_time_a.value(0));
                assert_eq!(localtimestamp_a.value(row), localtimestamp_a.value(0));
                assert_eq!(now_a.value(row), now_a.value(0));
                assert_eq!(curdate_a.value(row), curdate_a.value(0));
            }
        }
    }
}
