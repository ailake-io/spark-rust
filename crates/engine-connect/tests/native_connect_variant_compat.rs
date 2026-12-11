use engine_connect::{ConnectSession, proto};

#[tokio::test]
async fn connect_returns_variant_columns_with_pyspark_variant_marker() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: r#"SELECT parse_json('{"a": [1, 2]}') AS v, to_json(parse_json('{"b":1,"a":0.5}')) AS j"#
                .to_owned(),
            ..Default::default()
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should run VARIANT SQL natively");
    let batch = &batches[0];
    assert!(engine_sql::is_variant_type(batch.column(0).data_type()));
    let datafusion::arrow::datatypes::DataType::Struct(fields) = batch.column(0).data_type() else {
        unreachable!();
    };
    assert_eq!(
        fields[0].metadata().get("variant").map(String::as_str),
        Some("true")
    );
    let json = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("to_json returns STRING");
    assert_eq!(json.value(0), r#"{"a":0.5,"b":1}"#);
}
