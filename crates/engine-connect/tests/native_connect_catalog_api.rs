//! Relação Connect `Catalog` (`spark.catalog.*`) com as saídas do
//! `SparkConnectPlanner` do Spark 4.3.

use std::path::PathBuf;

use engine_connect::{ConnectSession, proto};
use proto::catalog::CatType;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "spark-rust-catalog-api-{}-{}",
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

fn relation(rel_type: proto::relation::RelType) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn sql_relation(query: &str) -> proto::Relation {
    relation(proto::relation::RelType::Sql(proto::Sql {
        query: query.to_owned(),
        ..Default::default()
    }))
}

async fn run(session: &ConnectSession, root: proto::Relation) -> Result<Vec<String>, String> {
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(root)),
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

async fn catalog(session: &ConnectSession, cat_type: CatType) -> Result<Vec<String>, String> {
    run(
        session,
        relation(proto::relation::RelType::Catalog(proto::Catalog {
            cat_type: Some(cat_type),
        })),
    )
    .await
}

async fn ok(session: &ConnectSession, cat_type: CatType) -> Vec<String> {
    catalog(session, cat_type).await.unwrap()
}

async fn sql(session: &ConnectSession, query: &str) {
    run(session, sql_relation(query))
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
}

async fn save_as_table(session: &ConnectSession, table: &str, query: &str, partition_by: &[&str]) {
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
                    partitioning_columns: partition_by.iter().map(|c| (*c).to_owned()).collect(),
                    ..Default::default()
                },
            )),
        })
        .await
        .unwrap();
}

async fn temp_view(session: &ConnectSession, name: &str, query: &str) {
    session
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::CreateDataframeView(
                proto::CreateDataFrameViewCommand {
                    input: Some(sql_relation(query)),
                    name: name.to_owned(),
                    is_global: false,
                    replace: true,
                },
            )),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn databases_and_current_database() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    assert_eq!(
        ok(&session, CatType::CurrentDatabase(Default::default())).await,
        ["| value |", "| default |"]
    );
    ok(
        &session,
        CatType::CreateDatabase(proto::CreateDatabase {
            db_name: "Sales".into(),
            if_not_exists: false,
            properties: [("comment".to_owned(), "money".to_owned())].into(),
        }),
    )
    .await;
    let location = format!("file:{}", dir.0.join("wh").display());
    let databases = ok(&session, CatType::ListDatabases(Default::default())).await;
    assert_eq!(
        databases[0],
        "| name | catalog | description | locationUri |"
    );
    assert_eq!(
        databases[1],
        format!("| default | spark_catalog | default database | {location} |")
    );
    assert_eq!(
        databases[2],
        format!("| sales | spark_catalog | money | {location}/sales.db |")
    );
    assert_eq!(
        ok(
            &session,
            CatType::DatabaseExists(proto::DatabaseExists {
                db_name: "sales".into()
            })
        )
        .await,
        ["| value |", "| true |"]
    );
    let missing = catalog(
        &session,
        CatType::GetDatabase(proto::GetDatabase {
            db_name: "nope".into(),
        }),
    )
    .await
    .unwrap_err();
    assert!(missing.contains("[SCHEMA_NOT_FOUND]"), "{missing}");

    ok(
        &session,
        CatType::SetCurrentDatabase(proto::SetCurrentDatabase {
            db_name: "sales".into(),
        }),
    )
    .await;
    assert_eq!(
        ok(&session, CatType::CurrentDatabase(Default::default())).await,
        ["| value |", "| sales |"]
    );
    ok(
        &session,
        CatType::SetCurrentDatabase(proto::SetCurrentDatabase {
            db_name: "default".into(),
        }),
    )
    .await;
    ok(
        &session,
        CatType::DropDatabase(proto::DropDatabase {
            db_name: "sales".into(),
            if_exists: false,
            cascade: false,
        }),
    )
    .await;
    assert_eq!(
        ok(
            &session,
            CatType::DatabaseExists(proto::DatabaseExists {
                db_name: "sales".into()
            })
        )
        .await,
        ["| value |", "| false |"]
    );
    assert_eq!(
        ok(&session, CatType::CurrentCatalog(Default::default())).await,
        ["| value |", "| spark_catalog |"]
    );
    let other = catalog(
        &session,
        CatType::SetCurrentCatalog(proto::SetCurrentCatalog {
            catalog_name: "x".into(),
        }),
    )
    .await
    .unwrap_err();
    assert!(
        other.contains("[CATALOG_NOT_FOUND] The catalog `x` not found."),
        "{other}"
    );
}

#[tokio::test]
async fn tables_columns_and_temp_views() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(
        &session,
        "events",
        "SELECT CAST(1 AS INT) AS id, named_struct('a', 1) AS s, 'x' AS p",
        &["p"],
    )
    .await;
    temp_view(&session, "tmp", "SELECT 1 AS a").await;

    assert_eq!(
        ok(&session, CatType::ListTables(Default::default())).await,
        [
            "| name | catalog | namespace | description | tableType | isTemporary |",
            "| events | spark_catalog | [default] | | MANAGED | false |",
            "| tmp | | [] | | TEMPORARY | true |",
        ]
    );
    assert_eq!(
        ok(
            &session,
            CatType::ListTables(proto::ListTables {
                db_name: None,
                pattern: Some("ev*".into()),
            })
        )
        .await
        .len(),
        2
    );
    assert_eq!(
        ok(
            &session,
            CatType::ListColumns(proto::ListColumns {
                table_name: "events".into(),
                db_name: None,
            })
        )
        .await,
        [
            "| name | description | dataType | nullable | isPartition | isBucket | isCluster |",
            "| id | | int | true | false | false | false |",
            "| s | | struct<a:int> | true | false | false | false |",
            "| p | | string | true | true | false | false |",
        ]
    );
    for (name, db, expected) in [
        ("events", None, true),
        ("default.events", None, true),
        ("events", Some("default"), true),
        ("tmp", None, true),
        ("nope", None, false),
    ] {
        let exists = ok(
            &session,
            CatType::TableExists(proto::TableExists {
                table_name: name.into(),
                db_name: db.map(str::to_owned),
            }),
        )
        .await;
        assert_eq!(exists[1], format!("| {expected} |"), "{name}");
    }
    let missing = catalog(
        &session,
        CatType::GetTable(proto::GetTable {
            table_name: "nope".into(),
            db_name: None,
        }),
    )
    .await
    .unwrap_err();
    assert!(
        missing.contains("[TABLE_OR_VIEW_NOT_FOUND] The table or view `nope` cannot be found."),
        "{missing}"
    );

    assert_eq!(
        ok(
            &session,
            CatType::DropTempView(proto::DropTempView {
                view_name: "tmp".into()
            })
        )
        .await,
        ["| value |", "| true |"]
    );
    assert_eq!(
        ok(
            &session,
            CatType::DropTempView(proto::DropTempView {
                view_name: "tmp".into()
            })
        )
        .await,
        ["| value |", "| false |"]
    );

    ok(
        &session,
        CatType::TruncateTable(proto::TruncateTable {
            table_name: "events".into(),
        }),
    )
    .await;
    assert_eq!(
        run(&session, sql_relation("SELECT count(*) AS n FROM events"))
            .await
            .unwrap(),
        ["| n |", "| 0 |"]
    );
    ok(
        &session,
        CatType::DropTable(proto::DropTable {
            table_name: "events".into(),
            if_exists: false,
            purge: false,
        }),
    )
    .await;
    assert!(!dir.0.join("wh/events").exists());
    sql(&session, "SHOW TABLES").await;
}

#[tokio::test]
async fn dropping_temp_view_reveals_table_and_properties_are_listed() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(&session, "t", "SELECT CAST(1 AS INT) AS a", &[]).await;
    temp_view(&session, "t", "SELECT 9 AS a").await;
    assert_eq!(
        run(&session, sql_relation("SELECT * FROM t"))
            .await
            .unwrap(),
        ["| a |", "| 9 |"]
    );
    ok(
        &session,
        CatType::DropTempView(proto::DropTempView {
            view_name: "t".into(),
        }),
    )
    .await;
    assert_eq!(
        run(&session, sql_relation("SELECT * FROM t"))
            .await
            .unwrap(),
        ["| a |", "| 1 |"]
    );
    assert_eq!(
        ok(
            &session,
            CatType::GetTableProperties(proto::GetTableProperties {
                table_name: "t".into()
            })
        )
        .await,
        ["| key | value |"]
    );
    let unsupported = catalog(&session, CatType::RefreshByPath(Default::default()))
        .await
        .unwrap_err();
    assert!(
        unsupported.contains("not supported by the native catalog yet"),
        "{unsupported}"
    );
}

#[tokio::test]
async fn merge_into_session_catalog_table_is_unsupported_like_spark() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(&session, "target", "SELECT CAST(1 AS INT) AS id", &[]).await;
    let merge = |table: &str| proto::Command {
        command_type: Some(proto::command::CommandType::MergeIntoTableCommand(
            proto::MergeIntoTableCommand {
                target_table_name: table.into(),
                source_table_plan: Some(sql_relation("SELECT 1 AS id")),
                ..Default::default()
            },
        )),
    };
    let error = session
        .execute_command(&merge("target"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(
            "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table `spark_catalog`.`default`.`target` does not support MERGE INTO TABLE."
        ),
        "{error}"
    );
    let error = session
        .execute_command(&merge("nope"))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("[TABLE_OR_VIEW_NOT_FOUND]"), "{error}");
}

fn read_table(name: &str) -> proto::Relation {
    relation(proto::relation::RelType::Read(proto::Read {
        read_type: Some(proto::read::ReadType::NamedTable(proto::read::NamedTable {
            unparsed_identifier: name.into(),
            options: Default::default(),
        })),
        is_streaming: false,
    }))
}

#[tokio::test]
async fn temp_views_and_read_table_follow_spark() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    // createOrReplaceTempView / registerTempTable (replace = true).
    temp_view(&session, "v", "SELECT 1 AS a").await;
    temp_view(&session, "v", "SELECT 2 AS a").await;
    // createTempView (replace = false) com a view já existente.
    let error = session
        .execute_command(&proto::Command {
            command_type: Some(proto::command::CommandType::CreateDataframeView(
                proto::CreateDataFrameViewCommand {
                    input: Some(sql_relation("SELECT 3 AS a")),
                    name: "V".into(),
                    is_global: false,
                    replace: false,
                },
            )),
        })
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `V` because it already exists."),
        "{error}"
    );
    assert_eq!(
        run(&session, read_table("v")).await.unwrap(),
        ["| a |", "| 2 |"]
    );

    save_as_table(&session, "t", "SELECT CAST(7 AS INT) AS b", &[]).await;
    for name in ["t", "default.t", "spark_catalog.default.t", "`default`.`t`"] {
        assert_eq!(
            run(&session, read_table(name)).await.unwrap(),
            ["| b |", "| 7 |"],
            "{name}"
        );
    }
    let error = run(&session, read_table("nope")).await.unwrap_err();
    assert!(
        error.contains("[TABLE_OR_VIEW_NOT_FOUND] The table or view `nope` cannot be found."),
        "{error}"
    );
}

#[tokio::test]
async fn builtin_functions() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    let exists = |name: &str, db: Option<&str>| {
        CatType::FunctionExists(proto::FunctionExists {
            function_name: name.to_owned(),
            db_name: db.map(str::to_owned),
        })
    };
    assert_eq!(
        ok(&session, exists("ABS", None)).await,
        ["| value |", "| true |"]
    );
    assert_eq!(
        ok(&session, exists("abs", Some("default"))).await,
        ["| value |", "| false |"]
    );
    assert_eq!(
        ok(&session, exists("no_such_fn", None)).await,
        ["| value |", "| false |"]
    );

    assert_eq!(
        ok(
            &session,
            CatType::GetFunction(proto::GetFunction {
                function_name: "Upper".into(),
                db_name: None,
            })
        )
        .await,
        [
            "| name | catalog | namespace | description | className | isTemporary |",
            "| upper | | | upper(str) - Returns `str` with all characters changed to uppercase. | org.apache.spark.sql.catalyst.expressions.Upper | true |",
        ]
    );
    let missing = catalog(
        &session,
        CatType::GetFunction(proto::GetFunction {
            function_name: "no_such_fn".into(),
            db_name: None,
        }),
    )
    .await
    .unwrap_err();
    assert!(
        missing.contains("[UNRESOLVED_ROUTINE] Cannot resolve routine `no_such_fn`"),
        "{missing}"
    );

    let listed = ok(
        &session,
        CatType::ListFunctions(proto::ListFunctions {
            db_name: None,
            pattern: Some("array_s*|abs".into()),
        }),
    )
    .await;
    let names: Vec<_> = listed[1..]
        .iter()
        .filter_map(|row| row.strip_prefix("| ")?.split(" |").next())
        .filter(|name| !name.is_empty() && !name.starts_with('|'))
        .collect();
    assert_eq!(names, ["abs", "array_size", "array_sort"]);
    let all = ok(&session, CatType::ListFunctions(Default::default())).await;
    assert!(all.len() > 500, "{}", all.len());
    let bad_db = catalog(
        &session,
        CatType::ListFunctions(proto::ListFunctions {
            db_name: Some("nope".into()),
            pattern: None,
        }),
    )
    .await
    .unwrap_err();
    assert!(bad_db.contains("[SCHEMA_NOT_FOUND]"), "{bad_db}");
}

#[tokio::test]
async fn list_views_and_partitions() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(
        &session,
        "parts",
        "SELECT * FROM VALUES (1, 'x', 10), (2, 'y', 10), (3, 'x', 20) AS t(v, b, a)",
        &["a", "b"],
    )
    .await;
    save_as_table(&session, "flat", "SELECT 1 AS v", &[]).await;
    temp_view(&session, "v_one", "SELECT 1 AS v").await;
    temp_view(&session, "w_two", "SELECT 2 AS v").await;

    let views = |db: Option<&str>, pattern: Option<&str>| {
        CatType::ListViews(proto::ListViews {
            db_name: db.map(str::to_owned),
            pattern: pattern.map(str::to_owned),
        })
    };
    assert_eq!(
        ok(&session, views(None, None)).await,
        [
            "| name | catalog | namespace | description | tableType | isTemporary |",
            "| v_one | | [] | | TEMPORARY | true |",
            "| w_two | | [] | | TEMPORARY | true |",
        ]
    );
    assert_eq!(
        ok(&session, views(Some("default"), Some("v*"))).await[1..],
        ["| v_one | | [] | | TEMPORARY | true |"]
    );

    let partitions = |name: &str| {
        CatType::ListPartitions(proto::ListPartitions {
            table_name: name.to_owned(),
        })
    };
    assert_eq!(
        ok(&session, partitions("parts")).await,
        [
            "| partition |",
            "| a=10/b=x |",
            "| a=10/b=y |",
            "| a=20/b=x |",
        ]
    );
    let flat = catalog(&session, partitions("flat")).await.unwrap_err();
    assert!(
        flat.contains("[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY]"),
        "{flat}"
    );
    let view = catalog(&session, partitions("v_one")).await.unwrap_err();
    assert!(
        view.contains("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE]"),
        "{view}"
    );
    let missing = catalog(&session, partitions("nope")).await.unwrap_err();
    assert!(missing.contains("TABLE_OR_VIEW_NOT_FOUND"), "{missing}");

    let analyze = |name: &str| {
        CatType::AnalyzeTable(proto::AnalyzeTable {
            table_name: name.to_owned(),
            no_scan: true,
        })
    };
    assert_eq!(ok(&session, analyze("parts")).await, ["| value |"]);
    let view = catalog(&session, analyze("v_one")).await.unwrap_err();
    assert!(
        view.contains("'Catalog.analyzeTable' expects a table"),
        "{view}"
    );
}

async fn create_table_string(
    session: &ConnectSession,
    name: &str,
    as_serde: bool,
) -> Result<String, String> {
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation(
                    proto::relation::RelType::Catalog(proto::Catalog {
                        cat_type: Some(CatType::GetCreateTableString(
                            proto::GetCreateTableString {
                                table_name: name.to_owned(),
                                as_serde,
                            },
                        )),
                    }),
                ))),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap()
        .value(0)
        .to_owned())
}

#[tokio::test]
async fn get_create_table_string_follows_show_create_table() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(
        &session,
        "parts",
        "SELECT * FROM VALUES (1, 'x', 10) AS t(v, b, a)",
        &["a", "b"],
    )
    .await;
    assert_eq!(
        create_table_string(&session, "parts", false).await.unwrap(),
        "CREATE TABLE spark_catalog.default.parts (\n  v INT,\n  a INT,\n  b STRING COLLATE UTF8_BINARY)\nUSING parquet\nPARTITIONED BY (a, b)\n"
    );
    let serde = create_table_string(&session, "parts", true)
        .await
        .unwrap_err();
    assert!(
        serde.contains("ON_DATA_SOURCE_TABLE_WITH_AS_SERDE"),
        "{serde}"
    );
    temp_view(&session, "tv", "SELECT 1 AS v").await;
    let view = create_table_string(&session, "tv", false)
        .await
        .unwrap_err();
    assert!(view.contains("ON_TEMPORARY_VIEW"), "{view}");
}

#[tokio::test]
async fn cache_table_lifecycle() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(&session, "t", "SELECT 1 AS v", &[]).await;
    let is_cached = |name: &str| {
        CatType::IsCached(proto::IsCached {
            table_name: name.to_owned(),
        })
    };
    let cache = |name: &str| {
        CatType::CacheTable(proto::CacheTable {
            table_name: name.to_owned(),
            storage_level: None,
        })
    };
    assert_eq!(
        ok(&session, is_cached("t")).await,
        ["| value |", "| false |"]
    );
    assert_eq!(ok(&session, cache("t")).await, ["| value |"]);
    assert_eq!(
        ok(&session, is_cached("t")).await,
        ["| value |", "| true |"]
    );
    assert_eq!(
        run(&session, sql_relation("SELECT * FROM t"))
            .await
            .unwrap(),
        ["| v |", "| 1 |"]
    );
    ok(
        &session,
        CatType::UncacheTable(proto::UncacheTable {
            table_name: "t".into(),
        }),
    )
    .await;
    assert_eq!(
        ok(&session, is_cached("t")).await,
        ["| value |", "| false |"]
    );
    ok(&session, cache("t")).await;
    ok(&session, CatType::ClearCache(Default::default())).await;
    assert_eq!(
        ok(&session, is_cached("t")).await,
        ["| value |", "| false |"]
    );
    let missing = catalog(&session, cache("nope")).await.unwrap_err();
    assert!(missing.contains("TABLE_OR_VIEW_NOT_FOUND"), "{missing}");
}

#[tokio::test]
async fn describe_table_lists_columns_and_partitions() {
    let dir = TempDir::new();
    let session = ConnectSession::with_catalog(dir.0.join("wh"), None).unwrap();
    save_as_table(
        &session,
        "parts",
        "SELECT * FROM VALUES (1, 'x', 10) AS t(v, b, a)",
        &["a"],
    )
    .await;
    temp_view(&session, "tv", "SELECT 1L AS id").await;
    assert_eq!(
        run(&session, sql_relation("DESCRIBE TABLE parts"))
            .await
            .unwrap(),
        [
            "| col_name | data_type | comment |",
            "| v | int | |",
            "| b | string | |",
            "| a | int | |",
            "| # Partition Information | | |",
            "| # col_name | data_type | comment |",
            "| a | int | |",
        ]
    );
    assert_eq!(
        run(&session, sql_relation("desc tv")).await.unwrap(),
        ["| col_name | data_type | comment |", "| id | bigint | |"]
    );
    let missing = run(&session, sql_relation("DESCRIBE nope"))
        .await
        .unwrap_err();
    assert!(missing.contains("TABLE_OR_VIEW_NOT_FOUND"), "{missing}");
}
