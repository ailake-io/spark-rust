use datafusion::arrow::array::{Array, Int32Array, ListArray, MapArray, StringArray, StructArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn from_json_parses_constant_struct_schema_with_nested_values_permissively() {
    let batches = NativeSession::new()
        .sql(
            "SELECT from_json(doc, 'struct<id:int,name:string,tags:array<string>,attrs:map<string,int>>') AS parsed \
             FROM VALUES \
                ('{\"id\":7,\"name\":\"Ada\",\"tags\":[\"rust\",2],\"attrs\":{\"ok\":3,\"bad\":\"x\"}}'), \
                ('{\"id\":\"bad\",\"name\":\"missing tags\"}'), \
                ('{'), \
                (CAST(NULL AS STRING)) \
             AS input(doc)",
        )
        .await
        .expect("from_json with constant DDL should plan")
        .collect()
        .await
        .expect("from_json should materialize nested Arrow values");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 4);
    let parsed = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json struct schema should return STRUCT");
    assert!(matches!(parsed.data_type(), DataType::Struct(fields) if fields.len() == 4));

    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(ids.value(0), 7);
    assert!(ids.is_null(1));
    assert!(ids.is_null(2));
    assert!(ids.is_null(3));

    let names = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(names.value(0), "Ada");
    assert_eq!(names.value(1), "missing tags");
    assert!(names.is_null(2));
    assert!(names.is_null(3));

    let tags = parsed
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(tags.value_length(0), 2);
    let tag_values = tags
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(tag_values.value(0), "rust");
    assert!(tag_values.is_null(1));
    assert!(tags.is_null(1));
    assert!(tags.is_null(2));
    assert!(tags.is_null(3));

    let attrs = parsed
        .column(3)
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    assert_eq!(attrs.value_length(0), 2);
    let map_values = attrs
        .entries()
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(map_values.value(0), 3);
    assert!(map_values.is_null(1));
    assert!(attrs.is_null(1));
    assert!(attrs.is_null(2));
    assert!(attrs.is_null(3));
}

#[tokio::test]
async fn from_json_returns_null_for_null_top_level_and_rejects_nonempty_options() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('null', 'array<int>') AS value")
        .await
        .expect("top-level NULL JSON should plan")
        .collect()
        .await
        .expect("top-level NULL JSON should execute");
    assert!(batches[0].column(0).is_null(0));

    let result = NativeSession::new()
        .sql("SELECT from_json(doc, 'array<int>', map('mode', 'FAILFAST')) FROM VALUES ('[1]') AS input(doc)")
        .await
        .expect("nonempty options should reach execution")
        .collect()
        .await;
    assert!(
        result.is_err(),
        "nonempty options need explicit unsupported error"
    );
}
