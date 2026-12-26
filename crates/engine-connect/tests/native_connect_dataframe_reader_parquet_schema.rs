use datafusion::arrow::array::{Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use engine_sql::NativeSession;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

fn temp_parquet_dir() -> PathBuf {
    std::env::temp_dir().join(format!(
        "spark-rust-reader-parquet-{}",
        uuid::Uuid::new_v4()
    ))
}

fn relation(path: &str, schema: Option<&str>, options: &[(&str, &str)]) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("parquet".to_owned()),
                schema: schema.map(str::to_owned),
                options: options
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect(),
                paths: vec![path.to_owned()],
                ..Default::default()
            })),
            ..Default::default()
        })),
    }
}

async fn write_fixture(path: &PathBuf) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![10, 20])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .expect("valid parquet input batch");
    let writer = NativeSession::new();
    writer
        .register_batch("parquet_fixture", batch)
        .expect("register parquet input");
    writer
        .sql("SELECT * FROM parquet_fixture")
        .await
        .expect("build parquet input query")
        .write_parquet(path.to_str().expect("UTF-8 temp path"))
        .await
        .expect("write parquet fixture");
}

#[tokio::test]
async fn connect_parquet_reader_applies_explicit_schema_projection() {
    let path = temp_parquet_dir();
    write_fixture(&path).await;
    let request = proto::ExecutePlanRequest {
        plan: Some(proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation(
                path.to_str().expect("UTF-8 temp path"),
                Some("label STRING"),
                &[],
            ))),
        }),
        ..Default::default()
    };

    let result = ConnectSession::new().execute_plan_batches(&request).await;
    let _ = fs::remove_dir_all(path);
    let batches = result.expect("explicit parquet schema should project the requested field");
    assert_eq!(batches[0].num_columns(), 1);
    assert_eq!(batches[0].schema().field(0).name(), "label");
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("projected field should keep its Spark STRING type");
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("b")]
    );
}

#[tokio::test]
async fn connect_parquet_reader_accepts_merge_schema_and_rebase_options() {
    let path = temp_parquet_dir();
    write_fixture(&path).await;
    let request = proto::ExecutePlanRequest {
        plan: Some(proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation(
                path.to_str().expect("UTF-8 temp path"),
                None,
                &[("mergeSchema", "true"), ("datetimeRebaseMode", "LEGACY"), ("int96RebaseMode", "EXCEPTION")],
            ))),
        }),
        ..Default::default()
    };

    let result = ConnectSession::new().execute_plan_batches(&request).await;
    let _ = fs::remove_dir_all(path);
    let batches = result.expect("Spark's Parquet read options are supported");
    assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 2);
}
