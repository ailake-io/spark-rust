use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray};
use datafusion::arrow::datatypes::DataType;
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
async fn connect_json_functions_match_spark_shapes_nulls_and_invalid_json() {
    let relation = sql_relation(
        "WITH input(doc, path, array_json, object_json) AS (VALUES \
            ('{\"a\":\"b\"}', '$.a', '[1,2,[3]]', '{\"first\":1,\"nested\":{\"inner\":2}}'), \
            ('[{\"a\":\"x\"},{\"a\":\"y\"}]', '$[*].a', '[]', '{}'), \
            ('{\"a\":', '$.a', '[1,2', '{\"broken\":'), \
            (CAST(NULL AS STRING), '$.a', CAST(NULL AS STRING), CAST(NULL AS STRING)) \
        ) \
        SELECT get_json_object(doc, path) AS extracted, \
               json_array_length(array_json) AS array_length, \
               json_object_keys(object_json) AS object_keys \
        FROM input",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect SQL should execute native JSON functions");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 4);
    let extracted = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("get_json_object returns STRING");
    assert_eq!(extracted.value(0), "b");
    assert_eq!(extracted.value(1), r#"["x","y"]"#);
    assert!(extracted.is_null(2));
    assert!(extracted.is_null(3));

    let array_length = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("json_array_length returns INT");
    assert_eq!(array_length.data_type(), &DataType::Int32);
    assert_eq!(array_length.value(0), 3);
    assert_eq!(array_length.value(1), 0);
    assert!(array_length.is_null(2));
    assert!(array_length.is_null(3));

    let object_keys = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("json_object_keys returns an array of strings");
    assert!(
        matches!(object_keys.data_type(), DataType::List(field) if field.data_type() == &DataType::Utf8)
    );
    assert_eq!(object_keys.value_length(0), 2);
    let keys = object_keys
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("object keys are strings");
    assert_eq!(keys.value(0), "first");
    assert_eq!(keys.value(1), "nested");
    assert!(!object_keys.is_null(1));
    assert_eq!(object_keys.value_length(1), 0);
    assert!(object_keys.is_null(2));
    assert!(object_keys.is_null(3));
}
