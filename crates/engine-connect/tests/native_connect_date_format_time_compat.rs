use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

#[tokio::test]
async fn connect_date_format_accepts_time_values() {
    let session = ConnectSession::new();
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT \
                date_format(TIME '14:30:45.500', 'HH:mm:ss') AS whole_seconds, \
                date_format(TIME '14:30:45.500', 'HH:mm:ss.SSS') AS milliseconds, \
                date_format(CAST(NULL AS TIME), 'HH:mm:ss') AS null_time"
                .to_owned(),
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
        .expect("Connect date_format should execute for TIME");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Utf8);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), "14:30:45");
    assert_eq!(values[1].value(0), "14:30:45.500");
    assert!(values[2].is_null(0));
}
