//! `DataFrameWriter.saveAsTable`/`insertInto` com o catálogo de sessão do
//! Spark 4.3 (`spark.sql.catalogImplementation` = `in-memory` ou `hive`).

use std::path::{Path, PathBuf};

use engine_connect::{ConnectSession, proto};
use proto::write_operation::{SaveMode, save_table::TableSaveMethod};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("spark-rust-save-table-{}", uuid()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn warehouse(&self) -> PathBuf {
        self.0.join("spark-warehouse")
    }
    fn metastore(&self) -> PathBuf {
        self.0.join("metastore_db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn uuid() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn memory_session(dir: &TempDir) -> ConnectSession {
    ConnectSession::with_catalog(dir.warehouse(), None).unwrap()
}

fn hive_session(dir: &TempDir) -> ConnectSession {
    ConnectSession::with_catalog(dir.warehouse(), Some(dir.metastore())).unwrap()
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

#[derive(Default)]
struct Write<'a> {
    format: Option<&'a str>,
    partition_by: &'a [&'a str],
    options: &'a [(&'a str, &'a str)],
}

fn command(
    table: &str,
    query: &str,
    method: TableSaveMethod,
    mode: SaveMode,
    settings: Write<'_>,
) -> proto::Command {
    proto::Command {
        command_type: Some(proto::command::CommandType::WriteOperation(
            proto::WriteOperation {
                input: Some(sql_relation(query)),
                source: settings.format.map(str::to_owned),
                save_type: Some(proto::write_operation::SaveType::Table(
                    proto::write_operation::SaveTable {
                        table_name: table.to_owned(),
                        save_method: method as i32,
                    },
                )),
                mode: mode as i32,
                partitioning_columns: settings
                    .partition_by
                    .iter()
                    .map(|column| (*column).to_owned())
                    .collect(),
                options: settings
                    .options
                    .iter()
                    .map(|(key, value)| proto::OrderedOption {
                        key: (*key).to_owned(),
                        value: (*value).to_owned(),
                    })
                    .collect(),
                ..Default::default()
            },
        )),
    }
}

async fn save(
    session: &ConnectSession,
    table: &str,
    query: &str,
    mode: SaveMode,
) -> Result<(), String> {
    save_with(session, table, query, mode, Write::default()).await
}

async fn save_with(
    session: &ConnectSession,
    table: &str,
    query: &str,
    mode: SaveMode,
    settings: Write<'_>,
) -> Result<(), String> {
    session
        .execute_command(&command(
            table,
            query,
            TableSaveMethod::SaveAsTable,
            mode,
            settings,
        ))
        .await
        .map_err(|error| error.to_string())
}

async fn insert(
    session: &ConnectSession,
    table: &str,
    query: &str,
    mode: SaveMode,
) -> Result<(), String> {
    session
        .execute_command(&command(
            table,
            query,
            TableSaveMethod::InsertInto,
            mode,
            Write::default(),
        ))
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

fn data_files(path: &Path) -> usize {
    std::fs::read_dir(path)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if entry.path().is_dir() {
                        data_files(&entry.path())
                    } else {
                        usize::from(!name.starts_with('_') && !name.starts_with('.'))
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

#[tokio::test]
async fn save_as_table_creates_managed_parquet_table_in_warehouse() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    save(
        &session,
        "T",
        "SELECT CAST(1 AS INT) AS a, 'x' AS b",
        SaveMode::Unspecified,
    )
    .await
    .unwrap();
    // Nome normalizado em minúsculas; local padrão `<warehouse>/<tabela>`.
    assert!(data_files(&dir.warehouse().join("t")) > 0);
    let expected = ["| a | b |", "| 1 | x |"];
    assert_eq!(rows(&session, "SELECT * FROM t").await, expected);
    assert_eq!(rows(&session, "SELECT * FROM default.t").await, expected);

    let error = save(
        &session,
        "t",
        "SELECT CAST(9 AS INT) AS a, 'z' AS b",
        SaveMode::ErrorIfExists,
    )
    .await
    .unwrap_err();
    assert!(
        error.contains("[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `spark_catalog`.`default`.`t` because it already exists."),
        "{error}"
    );
    save(
        &session,
        "t",
        "SELECT CAST(9 AS INT) AS a, 'z' AS b",
        SaveMode::Ignore,
    )
    .await
    .unwrap();
    assert_eq!(rows(&session, "SELECT * FROM t").await, expected);
}

#[tokio::test]
async fn save_as_table_append_resolves_columns_by_name_like_spark_docs() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    // Exemplo do scaladoc de saveAsTable.
    save(
        &session,
        "t1",
        "SELECT CAST(1 AS INT) AS i, CAST(2 AS INT) AS j",
        SaveMode::Overwrite,
    )
    .await
    .unwrap();
    save(
        &session,
        "t1",
        "SELECT CAST(3 AS INT) AS j, CAST(4 AS INT) AS i",
        SaveMode::Append,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&session, "SELECT * FROM t1 ORDER BY i").await,
        ["| i | j |", "| 1 | 2 |", "| 4 | 3 |"]
    );
    // Append converte tipos com as regras ANSI e aceita NULL (colunas nullable).
    save(
        &session,
        "t1",
        "SELECT CAST(NULL AS INT) AS I, CAST(5 AS BIGINT) AS J",
        SaveMode::Append,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(
            &session,
            "SELECT count(*) AS n FROM t1 WHERE i IS NULL AND j = 5"
        )
        .await,
        ["| n |", "| 1 |"]
    );
}

#[tokio::test]
async fn save_as_table_append_validates_existing_table_like_spark() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    save(
        &session,
        "t",
        "SELECT CAST(1 AS INT) AS a, CAST(2 AS INT) AS b",
        SaveMode::Overwrite,
    )
    .await
    .unwrap();

    let format = save_with(
        &session,
        "t",
        "SELECT CAST(1 AS INT) AS a, CAST(2 AS INT) AS b",
        SaveMode::Append,
        Write {
            format: Some("csv"),
            ..Write::default()
        },
    )
    .await
    .unwrap_err();
    assert!(format.contains("[_LEGACY_ERROR_TEMP_1159] The format of the existing table default.t is `ParquetFileFormat`. It doesn't match the specified format `CSVFileFormat`."), "{format}");

    let count = save(
        &session,
        "t",
        "SELECT CAST(1 AS INT) AS a",
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(count.contains("[_LEGACY_ERROR_TEMP_1161] The column number of the existing table default.t (struct<a:int,b:int>) doesn't match the data schema (struct<a:int>)."), "{count}");

    let resolve = save(
        &session,
        "t",
        "SELECT CAST(1 AS INT) AS a, CAST(2 AS INT) AS c",
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(
        resolve
            .contains("[_LEGACY_ERROR_TEMP_1162] Cannot resolve 'b' given input columns: [a, c]."),
        "{resolve}"
    );

    let partition = save_with(
        &session,
        "t",
        "SELECT CAST(1 AS INT) AS a, CAST(2 AS INT) AS b",
        SaveMode::Append,
        Write {
            partition_by: &["b"],
            ..Write::default()
        },
    )
    .await
    .unwrap_err();
    assert!(partition.contains("[_LEGACY_ERROR_TEMP_1163] Specified partitioning does not match that of the existing table default.t. Specified partition columns: [b]. Existing partition columns: []."), "{partition}");

    let unsafe_cast = save(
        &session,
        "t",
        "SELECT 'x' AS a, CAST(2 AS INT) AS b",
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(unsafe_cast.contains("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table `spark_catalog`.`default`.`t`: Cannot safely cast `a` \"STRING\" to \"INT\"."), "{unsafe_cast}");
    assert_eq!(
        rows(&session, "SELECT * FROM t").await,
        ["| a | b |", "| 1 | 2 |"]
    );
}

#[tokio::test]
async fn partitioned_tables_store_partition_columns_last() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    save_with(
        &session,
        "events",
        "SELECT * FROM (VALUES (CAST(1 AS INT), 'a', 'x'), (CAST(2 AS INT), 'b', NULL)) AS v(id, p, label)",
        SaveMode::ErrorIfExists,
        Write { partition_by: &["P"], ..Write::default() },
    )
    .await
    .unwrap();
    assert!(dir.warehouse().join("events/p=a").is_dir());
    assert_eq!(
        rows(&session, "SELECT * FROM events ORDER BY id").await,
        ["| id | label | p |", "| 1 | x | a |", "| 2 | | b |"]
    );
    // insertInto usa posição no schema da tabela (partição por último).
    insert(
        &session,
        "events",
        "SELECT CAST(3 AS INT), 'y', 'c'",
        SaveMode::Append,
    )
    .await
    .unwrap();
    save_with(
        &session,
        "events",
        "SELECT 'a' AS p, CAST(4 AS INT) AS id, 'z' AS label",
        SaveMode::Append,
        Write {
            partition_by: &["p"],
            ..Write::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&session, "SELECT id, p FROM events ORDER BY id").await,
        [
            "| id | p |",
            "| 1 | a |",
            "| 2 | b |",
            "| 3 | c |",
            "| 4 | a |"
        ]
    );
    let all = save_with(
        &session,
        "all_parts",
        "SELECT 'a' AS p",
        SaveMode::ErrorIfExists,
        Write {
            partition_by: &["p"],
            ..Write::default()
        },
    )
    .await
    .unwrap_err();
    assert!(all.contains("[ALL_PARTITION_COLUMNS_NOT_ALLOWED]"), "{all}");
}

#[tokio::test]
async fn insert_into_follows_spark_rules() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    let missing = insert(&session, "nope", "SELECT 1", SaveMode::Append)
        .await
        .unwrap_err();
    assert!(
        missing.contains("[TABLE_OR_VIEW_NOT_FOUND] The table or view `nope` cannot be found."),
        "{missing}"
    );

    save(
        &session,
        "target",
        "SELECT CAST(1 AS INT) AS value",
        SaveMode::ErrorIfExists,
    )
    .await
    .unwrap();
    insert(
        &session,
        "target",
        "SELECT CAST(2 AS BIGINT) AS other",
        SaveMode::Append,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&session, "SELECT * FROM target ORDER BY value").await,
        ["| value |", "| 1 |", "| 2 |"]
    );

    let overflow = insert(
        &session,
        "target",
        "SELECT CAST(3000000000 AS BIGINT)",
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(overflow.contains("[CAST_OVERFLOW_IN_TABLE_INSERT] Fail to assign a value of \"BIGINT\" type to the \"INT\" type column or variable `value` due to an overflow."), "{overflow}");
    let arity = insert(
        &session,
        "target",
        "SELECT 1 AS a, 2 AS b",
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(arity.contains("[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS] Cannot write to `spark_catalog`.`default`.`target`, the reason is too many data columns:"), "{arity}");

    let mut partitioned = command(
        "target",
        "SELECT 1",
        TableSaveMethod::InsertInto,
        SaveMode::Append,
        Write {
            partition_by: &["value"],
            ..Write::default()
        },
    );
    let error = session
        .execute_command(&partitioned)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("[PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO]"),
        "{error}"
    );
    if let Some(proto::command::CommandType::WriteOperation(write)) =
        partitioned.command_type.as_mut()
    {
        write.partitioning_columns.clear();
        write.bucket_by = Some(proto::write_operation::BucketBy {
            bucket_column_names: vec!["value".into()],
            num_buckets: 2,
        });
    }
    let error = session
        .execute_command(&partitioned)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("'insertInto' does not support bucketBy right now."),
        "{error}"
    );

    insert(
        &session,
        "target",
        "SELECT CAST(7 AS INT)",
        SaveMode::Overwrite,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&session, "SELECT * FROM target").await,
        ["| value |", "| 7 |"]
    );
}

#[tokio::test]
async fn overwrite_rejects_reading_from_the_target_table() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    save(
        &session,
        "t",
        "SELECT CAST(1 AS INT) AS a",
        SaveMode::ErrorIfExists,
    )
    .await
    .unwrap();
    let error = save(
        &session,
        "t",
        "SELECT a + 1 AS a FROM t",
        SaveMode::Overwrite,
    )
    .await
    .unwrap_err();
    assert!(error.contains("[UNSUPPORTED_OVERWRITE.TABLE] Can't overwrite the target that is also being read from. The target table is `spark_catalog`.`default`.`t`."), "{error}");
    let error = insert(
        &session,
        "t",
        "SELECT a FROM default.t",
        SaveMode::Overwrite,
    )
    .await
    .unwrap_err();
    assert!(error.contains("UNSUPPORTED_OVERWRITE.TABLE"), "{error}");
    // Dados preservados.
    assert_eq!(rows(&session, "SELECT * FROM t").await, ["| a |", "| 1 |"]);
    save(
        &session,
        "t",
        "SELECT CAST(5 AS INT) AS z",
        SaveMode::Overwrite,
    )
    .await
    .unwrap();
    assert_eq!(rows(&session, "SELECT * FROM t").await, ["| z |", "| 5 |"]);
}

#[tokio::test]
async fn managed_location_and_external_path_follow_spark() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    std::fs::create_dir_all(dir.warehouse().join("taken")).unwrap();
    std::fs::write(dir.warehouse().join("taken/file"), "x").unwrap();
    let error = save(&session, "taken", "SELECT 1 AS a", SaveMode::ErrorIfExists)
        .await
        .unwrap_err();
    assert!(error.contains("[LOCATION_ALREADY_EXISTS] Cannot name the managed table as `spark_catalog`.`default`.`taken`, as its associated location"), "{error}");

    let external = dir.0.join("external");
    let path = external.to_string_lossy().into_owned();
    save_with(
        &session,
        "ext",
        "SELECT CAST(1 AS INT) AS a",
        SaveMode::ErrorIfExists,
        Write {
            format: Some("json"),
            options: &[("path", &path)],
            ..Write::default()
        },
    )
    .await
    .unwrap();
    assert!(data_files(&external) > 0);
    assert_eq!(
        rows(&session, "SELECT * FROM ext").await,
        ["| a |", "| 1 |"]
    );

    let error = save_with(
        &session,
        "ext2",
        "SELECT CAST(1 AS INT) AS a",
        SaveMode::ErrorIfExists,
        Write {
            format: Some("json"),
            options: &[("path", &path)],
            ..Write::default()
        },
    )
    .await
    .unwrap_err();
    assert!(error.contains("[_LEGACY_ERROR_TEMP_1241] CREATE-TABLE-AS-SELECT cannot create table with location to a non-empty directory"), "{error}");
}

#[tokio::test]
async fn catalog_is_shared_by_sessions_and_persisted_only_with_hive() {
    let dir = TempDir::new();
    let first = memory_session(&dir);
    save(
        &first,
        "shared",
        "SELECT CAST(1 AS INT) AS a",
        SaveMode::ErrorIfExists,
    )
    .await
    .unwrap();
    // Outra sessão do mesmo servidor enxerga a tabela (SharedState.externalCatalog).
    let second = first.new_session_sharing_catalog();
    assert_eq!(
        rows(&second, "SELECT * FROM shared").await,
        ["| a |", "| 1 |"]
    );

    // in-memory: ao reiniciar, os metadados somem mas os arquivos ficam.
    let restarted = memory_session(&dir);
    let error = save(
        &restarted,
        "shared",
        "SELECT CAST(2 AS INT) AS a",
        SaveMode::ErrorIfExists,
    )
    .await
    .unwrap_err();
    assert!(error.contains("LOCATION_ALREADY_EXISTS"), "{error}");

    // hive: metadados persistem entre reinícios.
    let hive_dir = TempDir::new();
    let hive = hive_session(&hive_dir);
    save_with(
        &hive,
        "kept",
        "SELECT CAST(1 AS INT) AS a, 'x' AS p",
        SaveMode::ErrorIfExists,
        Write {
            format: Some("csv"),
            partition_by: &["p"],
            options: &[("header", "true")],
        },
    )
    .await
    .unwrap();
    drop(hive);
    let reopened = hive_session(&hive_dir);
    assert_eq!(
        rows(&reopened, "SELECT * FROM kept").await,
        ["| a | p |", "| 1 | x |"]
    );
    insert(
        &reopened,
        "kept",
        "SELECT CAST(2 AS INT), 'y'",
        SaveMode::Append,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&reopened, "SELECT * FROM kept ORDER BY a").await,
        ["| a | p |", "| 1 | x |", "| 2 | y |"]
    );
}

#[tokio::test]
async fn unknown_schema_and_unsupported_settings_are_rejected() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    let error = save(&session, "db.t", "SELECT 1 AS a", SaveMode::ErrorIfExists)
        .await
        .unwrap_err();
    assert!(
        error.contains("[SCHEMA_NOT_FOUND] The schema `spark_catalog`.`db` cannot be found."),
        "{error}"
    );
    let mut sorted = command(
        "t",
        "SELECT 1 AS a",
        TableSaveMethod::SaveAsTable,
        SaveMode::ErrorIfExists,
        Write::default(),
    );
    if let Some(proto::command::CommandType::WriteOperation(write)) = sorted.command_type.as_mut() {
        write.sort_column_names.push("a".into());
    }
    let error = session
        .execute_command(&sorted)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("[SORT_BY_WITHOUT_BUCKETING] sortBy must be used together with bucketBy."),
        "{error}"
    );
}

fn bucketed_command(
    table: &str,
    query: &str,
    mode: SaveMode,
    partition_by: &[&str],
    buckets: (i32, &[&str], &[&str]),
) -> proto::Command {
    let mut command = command(
        table,
        query,
        TableSaveMethod::SaveAsTable,
        mode,
        Write {
            partition_by,
            ..Write::default()
        },
    );
    if let Some(proto::command::CommandType::WriteOperation(write)) = command.command_type.as_mut()
    {
        write.bucket_by = Some(proto::write_operation::BucketBy {
            bucket_column_names: buckets.1.iter().map(|c| (*c).to_owned()).collect(),
            num_buckets: buckets.0,
        });
        write.sort_column_names = buckets.2.iter().map(|c| (*c).to_owned()).collect();
    }
    command
}

/// Nomes dos arquivos de dados (recursivo), relativos à tabela e ordenados.
fn bucket_files(root: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                pending.push(path);
            } else if !name.starts_with('.') && !name.starts_with('_') {
                let bucket = name.split('_').nth(1).unwrap().split('.').next().unwrap();
                let relative = dir.strip_prefix(root).unwrap().to_string_lossy();
                found.push(format!("{relative}/{bucket}"));
            }
        }
    }
    found.sort();
    found
}

#[tokio::test]
async fn bucket_by_writes_one_file_per_spark_murmur3_bucket() {
    let dir = TempDir::new();
    let session = hive_session(&dir);
    // Spark: hash(1) = -559580957, hash(2) = 1765031574, hash(3) = -1823081949;
    // pmod(_, 4) = 3, 2, 3.
    session
        .execute_command(&bucketed_command(
            "b",
            "SELECT * FROM VALUES (CAST(3 AS INT), 'c', 'x'), (1, 'a', 'x'), (2, 'b', 'y') AS t(id, v, p)",
            SaveMode::ErrorIfExists,
            &["p"],
            (4, &["ID"], &["v"]),
        ))
        .await
        .unwrap();
    let location = dir.warehouse().join("b");
    assert_eq!(bucket_files(&location), ["p=x/00003", "p=y/00002"]);
    assert_eq!(
        rows(&session, "SELECT * FROM b ORDER BY id").await,
        [
            "| id | v | p |",
            "| 1 | a | x |",
            "| 2 | b | y |",
            "| 3 | c | x |"
        ]
    );
    // sortBy: dentro do bucket as linhas ficam ordenadas por `v`.
    assert_eq!(
        rows(&session, "SELECT id FROM b WHERE p = 'x'").await,
        ["| id |", "| 1 |", "| 3 |"]
    );

    // Append exige o mesmo BucketSpec; insertInto grava nos buckets da tabela.
    let error = save_with(
        &session,
        "b",
        "SELECT 9 AS id, 'z' AS v, 'x' AS p",
        SaveMode::Append,
        Write {
            partition_by: &["p"],
            ..Write::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        error.contains("[_LEGACY_ERROR_TEMP_1164] Specified bucketing does not match that of the existing table default.b. Specified bucketing: not bucketed. Existing bucketing: 4 buckets, bucket columns: [id], sort columns: [v]."),
        "{error}"
    );
    insert(&session, "b", "SELECT 2, 'd', 'x'", SaveMode::Append)
        .await
        .unwrap();
    assert_eq!(
        bucket_files(&location),
        ["p=x/00002", "p=x/00003", "p=y/00002"]
    );

    // O BucketSpec persiste no metastore hive.
    let reopened = hive_session(&dir);
    reopened
        .execute_command(&bucketed_command(
            "b",
            "SELECT 3 AS id, 'e' AS v, 'y' AS p",
            SaveMode::Append,
            &["p"],
            (4, &["id"], &["v"]),
        ))
        .await
        .unwrap();
    assert_eq!(
        rows(&reopened, "SELECT count(*) AS n FROM b").await,
        ["| n |", "| 5 |"]
    );
}

#[tokio::test]
async fn bucket_by_validation_follows_spark() {
    let dir = TempDir::new();
    let session = memory_session(&dir);
    let error = |command: proto::Command| {
        let session = &session;
        async move {
            session
                .execute_command(&command)
                .await
                .unwrap_err()
                .to_string()
        }
    };
    let message = error(bucketed_command(
        "t",
        "SELECT 1 AS a",
        SaveMode::ErrorIfExists,
        &[],
        (0, &["a"], &[]),
    ))
    .await;
    assert!(message.contains("[INVALID_BUCKET_COUNT] Number of buckets should be greater than 0 but less than or equal to bucketing.maxBuckets (`100000`). Got `0`."), "{message}");
    let message = error(bucketed_command(
        "t",
        "SELECT 1 AS a",
        SaveMode::ErrorIfExists,
        &[],
        (2, &["nope"], &[]),
    ))
    .await;
    assert!(message.contains("[COLUMN_NOT_DEFINED_IN_TABLE] bucket column `nope` is not defined in table `spark_catalog`.`default`.`t`, defined table columns are: `a`."), "{message}");
    let message = error(bucketed_command(
        "t",
        "SELECT 1 AS a, 2 AS p",
        SaveMode::ErrorIfExists,
        &["p"],
        (2, &["p"], &[]),
    ))
    .await;
    assert!(message.contains("[_LEGACY_ERROR_TEMP_1166] Bucketing column 'p' should not be part of partition columns 'p'."), "{message}");
    let message = error(bucketed_command(
        "t",
        "SELECT 1 AS a, 2 AS p",
        SaveMode::ErrorIfExists,
        &["p"],
        (2, &["a"], &["p"]),
    ))
    .await;
    assert!(message.contains("[_LEGACY_ERROR_TEMP_1167] Bucket sorting column 'p' should not be part of partition columns 'p'."), "{message}");

    let mut path_write = bucketed_command(
        "t",
        "SELECT 1 AS a",
        SaveMode::ErrorIfExists,
        &[],
        (2, &["a"], &["a"]),
    );
    if let Some(proto::command::CommandType::WriteOperation(write)) =
        path_write.command_type.as_mut()
    {
        write.save_type = Some(proto::write_operation::SaveType::Path(
            dir.0.join("out").to_string_lossy().into_owned(),
        ));
    }
    let message = error(path_write).await;
    assert!(
        message.contains(
            "[_LEGACY_ERROR_TEMP_1313] 'save' does not support bucketBy and sortBy right now."
        ),
        "{message}"
    );
}
