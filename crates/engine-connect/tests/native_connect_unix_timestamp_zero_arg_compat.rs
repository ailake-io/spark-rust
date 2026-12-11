use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::test]
async fn connect_unix_timestamp_without_arguments_returns_current_epoch_seconds() {
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock should be after epoch")
        .as_secs() as i64;
    let session = ConnectSession::new();
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT unix_timestamp() AS now".to_owned(),
            ..Default::default()
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect zero-argument unix_timestamp should execute");
    let after = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock should be after epoch")
        .as_secs() as i64;

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Int64);
    }
    let now = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("unix_timestamp should return BIGINT");
    assert!((before..=after).contains(&now.value(0)));
}
