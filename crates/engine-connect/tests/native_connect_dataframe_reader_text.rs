use datafusion::arrow::array::StringArray;
use engine_connect::{ConnectSession, proto};
use std::fs;
use std::path::PathBuf;

fn relation(paths: &[&str], wholetext: Option<&str>, options: &[(&str, &str)]) -> proto::Relation {
    let mut options = options
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect::<Vec<_>>();
    if let Some(value) = wholetext {
        options.push(("wholetext".to_owned(), value.to_owned()));
    }
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("text".to_owned()),
                options: options.into_iter().collect(),
                paths: paths.iter().map(|path| (*path).to_owned()).collect(),
                ..Default::default()
            })),
            ..Default::default()
        })),
    }
}

fn temp_path(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "spark-rust-reader-text-{label}-{}",
        uuid::Uuid::new_v4()
    ))
}

async fn read(
    paths: &[&str],
    wholetext: Option<&str>,
    options: &[(&str, &str)],
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, String> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation(
                    paths, wholetext, options,
                ))),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

fn values(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<String> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("text reader returns STRING values")
                .iter()
                .map(|value| value.expect("text values are non-null").to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn connect_text_reader_splits_lf_crlf_cr_and_preserves_blank_records() {
    let file = temp_path("lines.txt");
    fs::write(&file, "one\r\ntwo\rthree\n\nlast\n").expect("write text fixture");

    let batches = read(&[file.to_str().unwrap()], None, &[])
        .await
        .expect("Spark text line endings are supported");
    let _ = fs::remove_file(file);
    assert_eq!(values(&batches), ["one", "two", "three", "", "last"]);
}

#[tokio::test]
async fn connect_text_reader_wholetext_keeps_file_contents_and_empty_files() {
    let dir = temp_path("wholetext");
    fs::create_dir_all(&dir).expect("create text fixture directory");
    let first = dir.join("a.txt");
    let empty = dir.join("b.txt");
    fs::write(&first, "first\r\nsecond\r").expect("write first text fixture");
    fs::write(&empty, "").expect("write empty text fixture");

    let batches = read(&[dir.to_str().unwrap()], Some("TRUE"), &[])
        .await
        .expect("case-insensitive wholetext option should be supported");
    let _ = fs::remove_dir_all(dir);
    let mut actual = values(&batches);
    actual.sort();
    assert_eq!(actual, ["", "first\r\nsecond\r"]);
}

#[tokio::test]
async fn connect_text_reader_recurses_visible_files_unions_paths_and_rejects_unsupported_options() {
    let dir = temp_path("tree");
    fs::create_dir_all(dir.join("nested")).expect("create nested text directory");
    fs::write(dir.join("top.txt"), "top\n").expect("write top-level fixture");
    fs::write(dir.join("nested/inner.txt"), "inner").expect("write nested fixture");
    fs::write(dir.join("_hidden.txt"), "hidden").expect("write hidden fixture");
    let extra = temp_path("extra.txt");
    fs::write(&extra, "extra").expect("write second path fixture");

    let batches = read(&[dir.to_str().unwrap(), extra.to_str().unwrap()], None, &[])
        .await
        .expect("visible files under directories and multiple paths are supported");
    let mut actual = values(&batches);
    actual.sort();
    assert_eq!(actual, ["extra", "inner", "top"]);

    let error = read(&[extra.to_str().unwrap()], None, &[("lineSep", "|")])
        .await
        .expect_err("unsupported text options must be rejected");
    assert!(error.contains("does not yet support options: linesep"));
    let _ = fs::remove_file(extra);
    let _ = fs::remove_dir_all(dir);
}
