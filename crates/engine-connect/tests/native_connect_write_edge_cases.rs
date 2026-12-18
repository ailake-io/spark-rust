//! Write edge cases that must behave as in Spark.

use engine_connect::{ConnectSession, proto};

#[tokio::test]
async fn insert_returns_no_columns() {
    let session = ConnectSession::new();
    session
        .execute_sql("CREATE TABLE t_insert (id BIGINT)")
        .await
        .expect("create table");
    let batches = session
        .execute_sql("INSERT INTO t_insert VALUES (1), (2)")
        .await
        .expect("insert");
    // Spark returns an empty result, not DataFusion's `count: UInt64` row.
    assert!(
        batches
            .iter()
            .all(|b| b.num_columns() == 0 && b.num_rows() == 0)
    );
    let rows: usize = session
        .execute_sql("SELECT * FROM t_insert")
        .await
        .expect("select")
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(rows, 2);
}

#[tokio::test]
async fn empty_dataframe_creates_iceberg_table() {
    let dir = std::env::temp_dir().join(format!("sr-empty-iceberg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let path = dir.join("t").to_string_lossy().into_owned();
    let empty = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Range(proto::Range {
            start: Some(0),
            end: 0,
            step: 1,
            num_partitions: None,
        })),
    };
    ConnectSession::new()
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::WriteOperation(
                proto::WriteOperation {
                    input: Some(empty),
                    source: Some("iceberg".into()),
                    save_type: Some(proto::write_operation::SaveType::Path(path)),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("empty Iceberg write should create the table");
    assert!(dir.join("t/metadata").is_dir());
    let _ = std::fs::remove_dir_all(&dir);
}
