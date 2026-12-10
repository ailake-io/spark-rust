use datafusion::arrow::array::{Array, StringArray};
use engine_connect::{ConnectSession, proto};
use std::fs;
use std::path::PathBuf;

fn csv_relation(path: &str, options: Vec<(&str, &str)>) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("CSV".to_owned()),
                schema: Some("name STRING, value STRING".to_owned()),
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

fn temp_csv(contents: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("spark-rust-reader-{}.csv", uuid::Uuid::new_v4()));
    fs::write(&path, contents).expect("write test CSV");
    path
}

#[tokio::test]
async fn connect_csv_reader_applies_case_insensitive_header_separator_and_null_options() {
    let path = temp_csv("name;value\r\nalpha;NULL\r\n\"be;ta\";\"x\\\"y\"\r\n");
    let relation = csv_relation(
        path.to_str().expect("UTF-8 temp path"),
        vec![("HEADER", "true"), ("SeP", ";"), ("NULLVALUE", "NULL")],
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
    let batches = result.expect("Connect CSV reader should apply supported options");

    let values = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("CSV schema should keep values as strings");
    assert!(values.is_null(0), "nullValue should map NULL to Arrow null");
    assert_eq!(
        values.value(1),
        "x\"y",
        "CSV quoting and escaping should work"
    );
    let names = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("CSV schema should keep names as strings");
    assert_eq!(names.value(1), "be;ta", "separator inside quotes is data");
}

#[tokio::test]
async fn connect_csv_reader_rejects_options_outside_the_native_subset() {
    let path = temp_csv("name,value\na,1\n");
    let relation = csv_relation(
        path.to_str().expect("UTF-8 temp path"),
        vec![("header", "true"), ("encoding", "ISO-8859-1")],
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
    let error = result.expect_err("non-UTF-8 encoding must be rejected");
    assert!(error.to_string().contains("only supports UTF-8"));
}
