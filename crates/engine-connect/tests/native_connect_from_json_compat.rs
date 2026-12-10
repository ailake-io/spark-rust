use datafusion::arrow::array::{Array, Int32Array, StringArray, StructArray};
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

#[tokio::test]
async fn connect_executes_native_from_json_structs_nulls_and_corrupt_rows() {
    let relation = sql_relation(
        "SELECT from_json(doc, 'struct<id:int,name:string>') AS parsed \
         FROM VALUES ('{\"id\":5,\"name\":\"five\"}'), ('{'), (CAST(NULL AS STRING)) \
         AS input(doc)",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should execute native from_json");

    let batch = &batches[0];
    let parsed = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json DDL should return STRUCT over Connect");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let names = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.value(0), 5);
    assert_eq!(names.value(0), "five");
    assert!(ids.is_null(1) && names.is_null(1));
    assert!(parsed.is_null(2));
}
