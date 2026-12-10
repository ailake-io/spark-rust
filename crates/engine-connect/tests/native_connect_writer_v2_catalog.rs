//! `DataFrameWriterV2` (`writeTo`) no catálogo de sessão do Spark 4.3.

use std::path::PathBuf;

use engine_connect::{ConnectSession, proto};
use proto::write_operation_v2::Mode;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "spark-rust-writer-v2-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn write_to(table: &str, query: &str, mode: Mode) -> proto::WriteOperationV2 {
    proto::WriteOperationV2 {
        input: Some(sql_relation(query)),
        table_name: table.to_owned(),
        mode: mode as i32,
        ..Default::default()
    }
}

async fn run(session: &ConnectSession, write: proto::WriteOperationV2) -> Result<(), String> {
    session
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::WriteOperationV2(write)),
        })
        .await
        .map_err(|error| error.to_string())
}

async fn rows(session: &ConnectSession, query: &str) -> Vec<String> {
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|line| line.starts_with('|'))
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect()
}

fn column(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn literal_true() -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(true)),
                ..Default::default()
            },
        )),
    }
}

#[tokio::test]
async fn create_replace_and_create_or_replace_are_ctas_and_rtas() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();

    let missing = run(&session, write_to("t", "SELECT 1 AS a", Mode::Replace))
        .await
        .unwrap_err();
    assert!(
        missing.contains("[TABLE_OR_VIEW_NOT_FOUND] The table or view `t` cannot be found."),
        "{missing}"
    );

    run(
        &session,
        write_to("t", "SELECT CAST(1 AS INT) AS a", Mode::Create),
    )
    .await
    .unwrap();
    assert!(dir.0.join("wh/t").is_dir());
    assert_eq!(rows(&session, "SELECT * FROM t").await, ["| a |", "| 1 |"]);

    let duplicate = run(
        &session,
        write_to("t", "SELECT CAST(2 AS INT) AS a", Mode::Create),
    )
    .await
    .unwrap_err();
    assert!(
        duplicate.contains("[TABLE_OR_VIEW_ALREADY_EXISTS]"),
        "{duplicate}"
    );

    run(&session, write_to("t", "SELECT 'x' AS b", Mode::Replace))
        .await
        .unwrap();
    assert_eq!(rows(&session, "SELECT * FROM t").await, ["| b |", "| x |"]);

    run(
        &session,
        write_to("t", "SELECT CAST(3 AS INT) AS c", Mode::CreateOrReplace),
    )
    .await
    .unwrap();
    run(
        &session,
        write_to("u", "SELECT CAST(4 AS INT) AS c", Mode::CreateOrReplace),
    )
    .await
    .unwrap();
    assert_eq!(
        rows(
            &session,
            "SELECT * FROM t UNION ALL SELECT * FROM u ORDER BY c"
        )
        .await,
        ["| c |", "| 3 |", "| 4 |"]
    );
}

#[tokio::test]
async fn using_partitioned_by_and_table_properties_are_kept_in_hive_catalog() {
    let dir = TempDir::new();
    let session =
        ConnectSession::with_catalog(dir.0.join("wh"), Some(dir.0.join("metastore_db"))).unwrap();
    let mut write = write_to(
        "events",
        "SELECT CAST(1 AS INT) AS id, 'a' AS p",
        Mode::Create,
    );
    write.provider = Some("json".into());
    write.partitioning_columns = vec![column("p")];
    write.table_properties.insert("owner".into(), "team".into());
    run(&session, write).await.unwrap();
    assert!(dir.0.join("wh/events/p=a").is_dir());
    let metastore =
        std::fs::read_to_string(dir.0.join("metastore_db/spark-rust-catalog.json")).unwrap();
    assert!(
        metastore.contains("\"owner\": \"team\"") && metastore.contains("\"provider\": \"json\""),
        "{metastore}"
    );

    let reopened =
        ConnectSession::with_catalog(dir.0.join("wh"), Some(dir.0.join("metastore_db"))).unwrap();
    assert_eq!(
        rows(&reopened, "SELECT * FROM events").await,
        ["| id | p |", "| 1 | a |"]
    );
}

#[tokio::test]
async fn append_and_overwrites_are_unsupported_on_v1_session_tables() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    let missing = run(&session, write_to("t", "SELECT 1 AS a", Mode::Append))
        .await
        .unwrap_err();
    assert!(missing.contains("[TABLE_OR_VIEW_NOT_FOUND]"), "{missing}");

    run(
        &session,
        write_to("t", "SELECT CAST(1 AS INT) AS a", Mode::Create),
    )
    .await
    .unwrap();
    let prefix = "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table `spark_catalog`.`default`.`t` does not support";
    let append = run(
        &session,
        write_to("t", "SELECT CAST(2 AS INT) AS a", Mode::Append),
    )
    .await
    .unwrap_err();
    assert!(
        append.contains(&format!("{prefix} append in batch mode.")),
        "{append}"
    );
    let dynamic = run(
        &session,
        write_to("t", "SELECT CAST(2 AS INT) AS a", Mode::OverwritePartitions),
    )
    .await
    .unwrap_err();
    assert!(
        dynamic.contains(&format!("{prefix} dynamic overwrite in batch mode.")),
        "{dynamic}"
    );
    let mut truncate = write_to("t", "SELECT CAST(2 AS INT) AS a", Mode::Overwrite);
    truncate.overwrite_condition = Some(literal_true());
    let truncate = run(&session, truncate).await.unwrap_err();
    assert!(
        truncate.contains(&format!("{prefix} truncate in batch mode.")),
        "{truncate}"
    );
    let mut filter = write_to("t", "SELECT CAST(2 AS INT) AS a", Mode::Overwrite);
    filter.overwrite_condition = Some(column("a"));
    let filter = run(&session, filter).await.unwrap_err();
    assert!(
        filter.contains(&format!("{prefix} overwrite by filter in batch mode.")),
        "{filter}"
    );
    assert_eq!(rows(&session, "SELECT * FROM t").await, ["| a |", "| 1 |"]);
}
