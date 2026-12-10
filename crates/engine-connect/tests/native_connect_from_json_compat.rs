use datafusion::arrow::array::{Array, Int32Array, StringArray, StructArray};
use engine_connect::{proto, ConnectSession};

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

#[tokio::test]
async fn connect_from_json_supports_spark_permissive_and_failfast_modes() {
    let session = ConnectSession::new();
    let permissive = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{', 'struct<id:int>', map('mode', 'PERMISSIVE')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect PERMISSIVE mode should keep malformed rows");
    let parsed = permissive[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT schema");
    assert!(parsed.column(0).is_null(0));

    let failfast = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{', 'struct<id:int>', map('mode', 'FAILFAST')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await;
    assert!(
        failfast.is_err(),
        "Connect FAILFAST mode must reject bad JSON"
    );

    let single_quotes = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{''id'': ''Ada''}', 'struct<id:string>') AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect from_json should match Spark's default single-quote support");
    let parsed = single_quotes[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let names = parsed
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(names.value(0), "Ada");

    let corrupt_record = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{bad', 'struct<id:int,raw_json:string>', map('columnNameOfCorruptRecord', 'raw_json')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should retain the original malformed record in the configured field");
    let parsed = corrupt_record[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let raw_json = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("corrupt record field should be STRING");
    assert_eq!(raw_json.value(0), "{bad");
}
