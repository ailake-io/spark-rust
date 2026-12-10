use datafusion::arrow::array::{Array, Date32Array, TimestampMicrosecondArray};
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
