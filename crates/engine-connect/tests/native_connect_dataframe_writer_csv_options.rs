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
async fn dataframe_writer_csv_options_apply_header_separator_and_null_value() {
    let path = std::env::temp_dir().join(format!(
        "spark-rust-connect-writer-csv-{}",
        uuid::Uuid::new_v4()
    ));
    let command = proto::Command {
        command_type: Some(proto::command::CommandType::WriteOperation(
            proto::WriteOperation {
                input: Some(sql_relation(
                    "SELECT 'Ada;Lovelace' AS name, CAST(NULL AS STRING) AS note, CAST(7 AS INT) AS age",
                )),
                source: Some("csv".into()),
                save_type: Some(proto::write_operation::SaveType::Path(
                    path.to_string_lossy().into_owned(),
                )),
                mode: proto::write_operation::SaveMode::ErrorIfExists as i32,
                options: [("HeAdEr", "true"), ("SEP", ";"), ("nullVALUE", "N/A")]
                    .into_iter()
                    .map(|(key, value)| proto::OrderedOption {
                        key: key.into(),
                        value: value.into(),
                    })
                    .collect(),
                ..Default::default()
            },
        )),
    };

    ConnectSession::new()
        .execute_command(&command)
        .await
        .expect("supported CSV write options should be applied");

    let part_file = std::fs::read_dir(&path)
        .expect("CSV writer should create an output directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|candidate| {
            candidate
                .extension()
                .is_some_and(|extension| extension == "csv")
        })
        .expect("CSV output part should exist");
    let contents = std::fs::read_to_string(part_file).expect("CSV part should be UTF-8");
    assert_eq!(contents, "name;note;age\n\"Ada;Lovelace\";N/A;7\n");

    std::fs::remove_dir_all(path).expect("temporary CSV output should be removed");
}
