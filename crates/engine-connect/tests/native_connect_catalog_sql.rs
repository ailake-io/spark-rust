//! Comandos SQL de catálogo (`CREATE/DROP DATABASE`, `DROP TABLE`,
//! `SHOW TABLES/DATABASES`, `USE`) com a semântica do Spark 4.3.

use std::path::PathBuf;

use engine_connect::{ConnectSession, proto};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "spark-rust-catalog-sql-{}-{}",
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

async fn sql(session: &ConnectSession, query: &str) -> Result<Vec<String>, String> {
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(
        datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string()
            .lines()
            .filter(|line| line.starts_with('|'))
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect(),
    )
}

async fn ok(session: &ConnectSession, query: &str) -> Vec<String> {
    sql(session, query)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

async fn save_as_table(session: &ConnectSession, table: &str, query: &str) {
    session
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::WriteOperation(
                proto::WriteOperation {
                    input: Some(sql_relation(query)),
                    save_type: Some(proto::write_operation::SaveType::Table(
                        proto::write_operation::SaveTable {
                            table_name: table.to_owned(),
                            save_method:
                                proto::write_operation::save_table::TableSaveMethod::SaveAsTable
                                    as i32,
                        },
                    )),
                    ..Default::default()
                },
            )),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn databases_follow_spark_session_catalog() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    assert_eq!(
        ok(&session, "SHOW DATABASES").await,
        ["| namespace |", "| default |"]
    );

    ok(&session, "CREATE DATABASE Sales COMMENT 'money'").await;
    assert!(dir.0.join("wh/sales.db").is_dir());
    save_as_table(&session, "root_table", "SELECT 1 AS x").await;
    assert!(dir.0.join("wh/root_table").is_dir());
    let duplicate = sql(&session, "CREATE SCHEMA sales").await.unwrap_err();
    assert!(
        duplicate.contains(
            "[SCHEMA_ALREADY_EXISTS] Cannot create schema `sales` because it already exists."
        ),
        "{duplicate}"
    );
    ok(&session, "CREATE NAMESPACE IF NOT EXISTS sales").await;
    let custom = dir.0.join("custom_db");
    ok(
        &session,
        &format!("CREATE DATABASE other LOCATION '{}'", custom.display()),
    )
    .await;
    assert!(custom.is_dir());
    assert_eq!(
        ok(&session, "SHOW SCHEMAS LIKE 'S*|default'").await,
        ["| namespace |", "| default |", "| sales |"]
    );

    save_as_table(&session, "sales.orders", "SELECT CAST(1 AS INT) AS id").await;
    assert!(dir.0.join("wh/sales.db/orders").is_dir());
    assert_eq!(
        ok(&session, "SELECT * FROM sales.orders").await,
        ["| id |", "| 1 |"]
    );

    let not_empty = sql(&session, "DROP DATABASE sales").await.unwrap_err();
    assert!(
        not_empty.contains(
            "[SCHEMA_NOT_EMPTY] Cannot drop a schema `sales` because it contains objects."
        ),
        "{not_empty}"
    );
    let default = sql(&session, "DROP DATABASE default").await.unwrap_err();
    assert!(
        default.contains("[UNSUPPORTED_FEATURE.DROP_DATABASE]"),
        "{default}"
    );
    let missing = sql(&session, "DROP DATABASE nope").await.unwrap_err();
    assert!(
        missing.contains("[SCHEMA_NOT_FOUND] The schema `spark_catalog`.`nope` cannot be found."),
        "{missing}"
    );
    ok(&session, "DROP DATABASE IF EXISTS nope").await;

    ok(&session, "DROP DATABASE sales CASCADE").await;
    assert!(!dir.0.join("wh/sales.db").exists());
    assert!(sql(&session, "SELECT * FROM sales.orders").await.is_err());
    assert_eq!(
        ok(&session, "SHOW DATABASES").await,
        ["| namespace |", "| default |", "| other |"]
    );
}

#[tokio::test]
async fn use_show_tables_and_drop_table() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(&session, "beta", "SELECT CAST(1 AS INT) AS a").await;
    save_as_table(&session, "alpha", "SELECT CAST(2 AS INT) AS a").await;
    session
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::CreateDataframeView(
                proto::CreateDataFrameViewCommand {
                    input: Some(sql_relation("SELECT 9 AS a")),
                    name: "tmp".into(),
                    is_global: false,
                    replace: false,
                },
            )),
        })
        .await
        .unwrap();
    assert_eq!(
        ok(&session, "SHOW TABLES").await,
        [
            "| namespace | tableName | isTemporary |",
            "| default | alpha | false |",
            "| default | beta | false |",
            "| | tmp | true |",
        ]
    );
    assert_eq!(
        ok(&session, "SHOW TABLES LIKE 'b*|tmp'").await,
        [
            "| namespace | tableName | isTemporary |",
            "| default | beta | false |",
            "| | tmp | true |",
        ]
    );

    ok(&session, "CREATE DATABASE s").await;
    ok(&session, "USE s").await;
    // Nomes sem qualificação passam a resolver no banco atual.
    save_as_table(&session, "beta", "SELECT CAST(3 AS INT) AS a").await;
    assert!(dir.0.join("wh/s.db/beta").is_dir());
    assert_eq!(ok(&session, "SELECT * FROM beta").await, ["| a |", "| 3 |"]);
    assert_eq!(
        ok(&session, "SELECT * FROM default.beta").await,
        ["| a |", "| 1 |"]
    );
    assert!(sql(&session, "SELECT * FROM alpha").await.is_err());
    assert_eq!(
        ok(&session, "SHOW TABLES FROM default LIKE 'a*'").await,
        [
            "| namespace | tableName | isTemporary |",
            "| default | alpha | false |"
        ]
    );
    let missing = sql(&session, "USE nope").await.unwrap_err();
    assert!(missing.contains("SCHEMA_NOT_FOUND"), "{missing}");
    ok(&session, "USE default").await;

    // DROP TABLE: gerenciada apaga os dados; temp view também é removida.
    ok(&session, "DROP TABLE alpha").await;
    assert!(!dir.0.join("wh/alpha").exists());
    assert!(sql(&session, "SELECT * FROM alpha").await.is_err());
    let missing = sql(&session, "DROP TABLE alpha").await.unwrap_err();
    assert!(
        missing.contains("[TABLE_OR_VIEW_NOT_FOUND] The table or view `alpha` cannot be found."),
        "{missing}"
    );
    ok(&session, "DROP TABLE IF EXISTS alpha").await;
    ok(&session, "DROP TABLE tmp").await;
    assert!(sql(&session, "SELECT * FROM tmp").await.is_err());
    ok(&session, "DROP TABLE s.beta").await;
    assert_eq!(
        ok(&session, "SHOW TABLES").await,
        [
            "| namespace | tableName | isTemporary |",
            "| default | beta | false |"
        ]
    );
}

#[tokio::test]
async fn temp_view_shadows_table_and_databases_persist_in_hive_mode() {
    let dir = TempDir::new();
    let metastore = Some(dir.0.join("metastore_db"));
    let session = ConnectSession::with_catalog(dir.0.join("wh"), metastore.clone()).unwrap();
    save_as_table(&session, "t", "SELECT CAST(1 AS INT) AS a").await;
    ok(&session, "CREATE DATABASE kept").await;
    session
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::CreateDataframeView(
                proto::CreateDataFrameViewCommand {
                    input: Some(sql_relation("SELECT 9 AS a")),
                    name: "t".into(),
                    is_global: false,
                    replace: false,
                },
            )),
        })
        .await
        .unwrap();
    assert_eq!(ok(&session, "SELECT * FROM t").await, ["| a |", "| 9 |"]);
    assert_eq!(
        ok(&session, "SELECT * FROM default.t").await,
        ["| a |", "| 1 |"]
    );

    let reopened = ConnectSession::with_catalog(dir.0.join("wh"), metastore).unwrap();
    assert_eq!(
        ok(&reopened, "SHOW DATABASES").await,
        ["| namespace |", "| default |", "| kept |"]
    );
    assert_eq!(ok(&reopened, "SELECT * FROM t").await, ["| a |", "| 1 |"]);
}

// Debug builds plan DDL through deep (unoptimized) frames: a big stack.
#[test]
fn ddl_like_views_and_partitions_follow_spark() {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(ddl_like_views_and_partitions())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn ddl_like_views_and_partitions() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    ok(&session, "CREATE TABLE b (a INT, b STRING) USING parquet CLUSTERED BY (a) SORTED BY (b) INTO 3 BUCKETS").await;
    let bad = sql(&session, "CREATE TABLE z (a INT) USING parquet CLUSTERED BY (a) INTO 0 BUCKETS")
        .await
        .unwrap_err();
    assert!(bad.contains("[INVALID_BUCKET_COUNT]"), "{bad}");

    // LIKE copies columns, bucketing and storage options; USING changes the provider.
    ok(&session, "ALTER TABLE b SET SERDEPROPERTIES ('k'='v')").await;
    ok(&session, "CREATE TABLE l LIKE b USING json").await;
    let create = ok(&session, "SHOW CREATE TABLE l").await.join("\n");
    assert!(create.contains("USING json"), "{create}");
    assert!(create.contains("'k' = 'v'"), "{create}");
    assert!(create.contains("INTO 3 BUCKETS"), "{create}");
    let exists = sql(&session, "CREATE TABLE l LIKE b").await.unwrap_err();
    assert!(exists.contains("[TABLE_OR_VIEW_ALREADY_EXISTS]"), "{exists}");
    ok(&session, "CREATE TABLE IF NOT EXISTS l LIKE b").await;

    // Persistent views keep comments and TBLPROPERTIES; table commands reject them.
    ok(&session, "CREATE VIEW v (x COMMENT 'cx') COMMENT 'vc' TBLPROPERTIES ('p'='q') AS SELECT a FROM b").await;
    ok(&session, "ALTER VIEW v SET TBLPROPERTIES ('p2'='q2')").await;
    ok(&session, "ALTER VIEW v UNSET TBLPROPERTIES ('p')").await;
    assert_eq!(ok(&session, "SHOW TBLPROPERTIES v").await, ["| key | value |", "| p2 | q2 |"]);
    let describe = ok(&session, "DESCRIBE EXTENDED v").await.join("\n");
    assert!(describe.contains("| x | int | cx |"), "{describe}");
    assert!(describe.contains("| Type | VIEW |"), "{describe}");
    assert!(describe.contains("| View Original Text | SELECT a FROM b |"), "{describe}");
    let truncate = sql(&session, "TRUNCATE TABLE v").await.unwrap_err();
    assert!(
        truncate.contains("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `spark_catalog`.`default`.`v` is a view."),
        "{truncate}"
    );
    let alter = sql(&session, "ALTER VIEW b SET TBLPROPERTIES ('a'='b')").await.unwrap_err();
    assert!(alter.contains("[EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE]"), "{alter}");
    ok(&session, "ALTER VIEW v RENAME TO w").await;
    let moved = sql(&session, "ALTER VIEW w RENAME TO other.w").await.unwrap_err();
    assert!(moved.contains("[RENAME_TABLE_SOURCE_DESTINATION_DATABASE_MISMATCH]"), "{moved}");

    // Partitions rename, survive TRUNCATE and read as nullable.
    ok(&session, "CREATE TABLE p (a INT, p STRING) USING parquet PARTITIONED BY (p)").await;
    ok(&session, "INSERT INTO p VALUES (1, 'x'), (2, 'y')").await;
    ok(&session, "ALTER TABLE p PARTITION (p='x') RENAME TO PARTITION (p='z')").await;
    let taken = sql(&session, "ALTER TABLE p PARTITION (p='z') RENAME TO PARTITION (p='y')")
        .await
        .unwrap_err();
    assert!(taken.contains("[PARTITIONS_ALREADY_EXIST]"), "{taken}");
    assert_eq!(ok(&session, "SHOW PARTITIONS p").await, ["| partition |", "| p=y |", "| p=z |"]);
    let shown = ok(&session, "SHOW TABLE EXTENDED LIKE 'p'").await.join("\n");
    assert!(shown.contains("Partition Columns: [`p`]"), "{shown}");
    ok(&session, "TRUNCATE TABLE p").await;
    assert_eq!(ok(&session, "SHOW PARTITIONS p").await, ["| partition |", "| p=y |", "| p=z |"]);
}
