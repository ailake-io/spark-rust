use datafusion::arrow::array::{Array, Int64Array, TimestampNanosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn timestamp_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        true,
    )]));
    let instants = TimestampNanosecondArray::from(vec![
        Some(-1),
        Some(1_234_567_899),
        Some(-1_234_567_899),
        None,
    ])
    .with_timezone("UTC");
    RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("nanosecond timestamp input batch should be valid")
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

fn function(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute("instant")],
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
async fn connect_unix_timestamp_converters_match_spark_units_and_nulls() {
    let session = ConnectSession::new();
    session
        .register_batch("unix_timestamp_connect_input", timestamp_input())
        .expect("register nanosecond timestamp input");
    let input = sql_relation("SELECT * FROM unix_timestamp_connect_input");
    let expressions = ["unix_micros", "unix_millis", "unix_seconds"]
        .iter()
        .map(|name| alias(function(name), name))
        .collect();
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve native unix timestamp conversions");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int64);
    }
    let micros = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_micros returns BIGINT");
    let millis = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_millis returns BIGINT");
    let seconds = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_seconds returns BIGINT");

    assert_eq!(micros.value(0), -1);
    assert_eq!(millis.value(0), -1);
    assert_eq!(seconds.value(0), -1);
    assert_eq!(micros.value(1), 1_234_567);
    assert_eq!(millis.value(1), 1_234);
    assert_eq!(seconds.value(1), 1);
    assert_eq!(micros.value(2), -1_234_568);
    assert_eq!(millis.value(2), -1_235);
    assert_eq!(seconds.value(2), -2);
    for column in [micros, millis, seconds] {
        assert!(column.is_null(3), "unix timestamp functions propagate NULL");
    }
}
