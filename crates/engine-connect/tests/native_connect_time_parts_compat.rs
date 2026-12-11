use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

#[tokio::test]
async fn connect_hour_minute_second_accept_time_and_string_inputs() {
    let session = ConnectSession::new();
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT \
                hour(TIME '13:59:59.999999') AS time_hour, \
                minute(TIME '13:59:59.999999') AS time_minute, \
                second(TIME '13:59:59.999999') AS time_second, \
                hour(DATE '2018-02-14') AS date_hour, \
                hour(TIMESTAMP '2018-02-14 12:58:59') AS timestamp_hour, \
                hour('2018-02-14 12:58:59') AS string_hour, \
                minute('2009-07-30 12:58:59') AS string_minute, \
                second('2018-02-14 12:58:59') AS string_second"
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
        .expect("Connect should plan Spark time-part functions for TIME and STRING");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Int32);
    }
    let parts = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("hour/minute/second should return INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(parts[0].value(0), 13);
    assert_eq!(parts[1].value(0), 59);
    assert_eq!(parts[2].value(0), 59);
    assert_eq!(parts[3].value(0), 0);
    assert_eq!(parts[4].value(0), 12);
    assert_eq!(parts[5].value(0), 12);
    assert_eq!(parts[6].value(0), 58);
    assert_eq!(parts[7].value(0), 59);
}
