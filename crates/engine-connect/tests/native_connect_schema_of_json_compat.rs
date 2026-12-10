use datafusion::arrow::array::StringArray;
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

async fn execute(
    query: &str,
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, engine_connect::ConnectError> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
}

#[tokio::test]
async fn connect_executes_native_schema_of_json() {
    let batches = execute("SELECT schema_of_json('{\"id\":1,\"tags\":[\"a\"]}') AS schema")
        .await
        .expect("Connect SQL should execute schema_of_json");

    let schema = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("schema_of_json returns STRING");
    assert_eq!(schema.value(0), "STRUCT<id: BIGINT, tags: ARRAY<STRING>>");
}

#[tokio::test]
async fn connect_rejects_null_and_malformed_schema_of_json_inputs() {
    assert!(
        execute("SELECT schema_of_json(CAST(NULL AS STRING))")
            .await
            .is_err(),
        "Spark rejects NULL JSON inputs"
    );
    assert!(
        execute("SELECT schema_of_json('{bad')").await.is_err(),
        "malformed JSON must fail inference"
    );
}
