use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};
use std::fs;
use std::path::PathBuf;

fn json_relation(path: &str, schema: Option<&str>, options: Vec<(&str, &str)>) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("JSON".to_owned()),
                schema: schema.map(str::to_owned),
                options: options
                    .into_iter()
                    .map(|(key, value)| (key.to_owned(), value.to_owned()))
                    .collect(),
                paths: vec![path.to_owned()],
                ..Default::default()
            })),
            ..Default::default()
        })),
    }
}

fn temp_json(contents: &str) -> PathBuf {
    let path =
        std::env::temp_dir().join(format!("spark-rust-reader-{}.json", uuid::Uuid::new_v4()));
    fs::write(&path, contents).expect("write test JSON");
    path
}

#[tokio::test]
async fn connect_json_reader_reads_json_lines_with_explicit_schema() {
    let path = temp_json("{\"name\":\"Ada\",\"age\":37}\n{\"name\":\"Lin\",\"age\":42}\n");
    let relation = json_relation(
        path.to_str().expect("UTF-8 temp path"),
        Some("name STRING, age BIGINT"),
        vec![("MULTILINE", "false"), ("inferSchema", "false")],
    );

    let result = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await;
    let _ = fs::remove_file(path);
    let batches = result.expect("Connect JSON Lines reader should accept supported options");
    let batch = &batches[0];

    assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
    assert_eq!(batch.column(1).data_type(), &DataType::Int64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name should be a string")
            .value(0),
        "Ada"
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("age should be BIGINT")
            .value(1),
        42
    );
}

#[tokio::test]
async fn connect_json_reader_infers_schema_for_json_lines_by_default() {
    let path = temp_json("{\"name\":\"Ada\",\"age\":37}\n{\"name\":\"Lin\",\"age\":42}\n");
    let relation = json_relation(path.to_str().expect("UTF-8 temp path"), None, vec![]);

    let result = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await;
    let _ = fs::remove_file(path);
    let batches = result.expect("JSON Lines reader should infer schema by default");
    // Spark's inference orders fields by name: age, name.
    assert_eq!(batches[0].schema().field(0).name(), "age");
    assert_eq!(batches[0].column(0).data_type(), &DataType::Int64);
    assert_eq!(batches[0].column(1).data_type(), &DataType::Utf8);
}

#[tokio::test]
async fn connect_json_reader_rejects_semantics_outside_the_native_subset() {
    let session = ConnectSession::new();
    let unsupported_multiline = json_relation("unused.json", None, vec![("multiLine", "true")]);
    let error = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(unsupported_multiline)),
            }),
            ..Default::default()
        })
        .await
        .expect_err("Spark multiline object semantics must not map to JSON-array mode");
    assert!(error.to_string().contains("only supports Spark JSON Lines"));

    let unsupported_option = json_relation("unused.json", None, vec![("allowComments", "true")]);
    let error = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(unsupported_option)),
            }),
            ..Default::default()
        })
        .await
        .expect_err("unsupported Jackson parser options must be rejected");
    assert!(
        error
            .to_string()
            .contains("does not implement option allowcomments")
    );
}
