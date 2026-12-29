use engine_connect::{ConnectSession, proto};
use std::collections::HashMap;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn text_write(
    path: &std::path::Path,
    query: &str,
    mode: proto::write_operation::SaveMode,
    options: HashMap<String, String>,
) -> proto::Command {
    proto::Command {
        command_type: Some(proto::command::CommandType::WriteOperation(
            proto::WriteOperation {
                input: Some(sql_relation(query)),
                source: Some("text".into()),
                save_type: Some(proto::write_operation::SaveType::Path(
                    path.to_string_lossy().into_owned(),
                )),
                mode: mode as i32,
                options: options
                    .into_iter()
                    .map(|(key, value)| proto::OrderedOption { key, value })
                    .collect(),
                ..Default::default()
            },
        )),
    }
}

fn part_files(path: &std::path::Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(path)
        .expect("text output directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("part-"))
        })
        .collect()
}

#[tokio::test]
async fn dataframe_writer_text_matches_spark_line_bytes_nulls_gzip_append_and_schema() {
    let session = ConnectSession::new();
    let path = std::env::temp_dir().join(format!(
        "spark-rust-connect-writer-text-{}",
        uuid::Uuid::new_v4()
    ));
    let line_options = HashMap::from([("LiNeSeP".into(), "¶".into())]);
    session
        .execute_command(&text_write(
            &path,
            "SELECT value FROM (VALUES (1, 'first'), (2, CAST(NULL AS STRING)), (3, 'last')) AS t(ord, value) ORDER BY ord",
            proto::write_operation::SaveMode::ErrorIfExists,
            line_options,
        ))
        .await
        .expect("text writer accepts one nullable string column and custom lineSep");
    let first_part = part_files(&path).pop().expect("initial part file");
    assert_eq!(
        first_part.extension().and_then(|ext| ext.to_str()),
        Some("txt")
    );
    assert_eq!(
        std::fs::read(&first_part).expect("read text part"),
        "first¶¶last¶".as_bytes(),
        "Spark writes null as an empty record and lineSep as its UTF-8 bytes"
    );

    let compressed_path = path.with_extension("gzip");
    let gzip_options = HashMap::from([
        ("lineSep".into(), "¶".into()),
        ("compression".into(), "gzip".into()),
    ]);
    session
        .execute_command(&text_write(
            &compressed_path,
            "SELECT 'compressed' AS value",
            proto::write_operation::SaveMode::ErrorIfExists,
            gzip_options.clone(),
        ))
        .await
        .expect("gzip compression is supported");
    let compressed_part = part_files(&compressed_path).pop().expect("gzip part file");
    assert_eq!(
        compressed_part.extension().and_then(|ext| ext.to_str()),
        Some("gz")
    );
    let compressed_bytes = std::fs::read(&compressed_part).expect("read gzip text part");
    assert!(
        compressed_bytes.starts_with(&[0x1f, 0x8b]),
        "expected gzip framing"
    );

    session
        .execute_command(&text_write(
            &compressed_path,
            "SELECT 'appended' AS value",
            proto::write_operation::SaveMode::Append,
            gzip_options,
        ))
        .await
        .expect("append adds another compressed text part");
    let parts = part_files(&compressed_path);
    assert_eq!(parts.len(), 2, "append preserves old part and adds one");
    assert!(
        parts.iter().all(|part| {
            std::fs::read(part).is_ok_and(|bytes| bytes.starts_with(&[0x1f, 0x8b]))
        })
    );
    assert!(path.join("_SUCCESS").is_file());

    let empty_line_sep = session
        .execute_command(&text_write(
            &path.with_extension("empty-separator"),
            "SELECT 'value' AS value",
            proto::write_operation::SaveMode::ErrorIfExists,
            HashMap::from([("lineSep".into(), String::new())]),
        ))
        .await;
    assert!(empty_line_sep.is_err(), "Spark rejects an empty lineSep");

    let invalid_schema = session
        .execute_command(&text_write(
            &path.with_extension("invalid"),
            "SELECT 1 AS value",
            proto::write_operation::SaveMode::ErrorIfExists,
            HashMap::new(),
        ))
        .await;
    assert!(invalid_schema.is_err(), "text requires one string column");

    std::fs::remove_dir_all(path).expect("remove text output");
    std::fs::remove_dir_all(compressed_path).expect("remove compressed text output");
}
