use datafusion::arrow::array::Int32Array;
use engine_connect::{ConnectSession, proto};
use proto::write_operation::{SaveMode, save_table::TableSaveMethod};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn save_table(table: &str, query: &str, method: TableSaveMethod, mode: SaveMode) -> proto::Command {
    proto::Command {
        command_type: Some(proto::command::CommandType::WriteOperation(
            proto::WriteOperation {
                input: Some(sql_relation(query)),
                save_type: Some(proto::write_operation::SaveType::Table(
                    proto::write_operation::SaveTable {
                        table_name: table.to_owned(),
                        save_method: method as i32,
                    },
                )),
                mode: mode as i32,
                ..Default::default()
            },
        )),
    }
}

async fn values(session: &ConnectSession, table: &str) -> Vec<i32> {
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(&format!(
                    "SELECT value FROM {table} ORDER BY value"
                )))),
            }),
            ..Default::default()
        })
        .await
        .expect("read table");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT column")
                .values()
                .to_vec()
        })
        .collect()
}

#[tokio::test]
async fn save_as_table_follows_spark_save_modes() {
    let session = ConnectSession::new();
    let t = "save_as_table_modes";
    let run = |q: &'static str, mode| {
        let command = save_table(t, q, TableSaveMethod::SaveAsTable, mode);
        let session = &session;
        async move { session.execute_command(&command).await }
    };

    run("SELECT CAST(1 AS INT) AS value", SaveMode::Unspecified)
        .await
        .expect("create");
    assert_eq!(values(&session, t).await, [1]);

    let err = run("SELECT CAST(9 AS INT) AS value", SaveMode::ErrorIfExists)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");

    run("SELECT CAST(9 AS INT) AS value", SaveMode::Ignore)
        .await
        .expect("ignore");
    assert_eq!(values(&session, t).await, [1]);

    run("SELECT CAST(2 AS INT) AS value", SaveMode::Append)
        .await
        .expect("append");
    assert_eq!(values(&session, t).await, [1, 2]);

    run("SELECT CAST(3 AS INT) AS value", SaveMode::Overwrite)
        .await
        .expect("overwrite");
    assert_eq!(values(&session, t).await, [3]);

    // Append em tabela ausente cria a tabela, como no Spark.
    session
        .execute_command(&save_table(
            "save_as_table_append_new",
            "SELECT CAST(5 AS INT) AS value",
            TableSaveMethod::SaveAsTable,
            SaveMode::Append,
        ))
        .await
        .expect("append creates");
    assert_eq!(values(&session, "save_as_table_append_new").await, [5]);
}

#[tokio::test]
async fn insert_into_resolves_by_position_and_requires_table() {
    let session = ConnectSession::new();
    let t = "insert_into_target";
    let insert = |q: &'static str, mode| {
        let command = save_table(t, q, TableSaveMethod::InsertInto, mode);
        let session = &session;
        async move { session.execute_command(&command).await }
    };

    let err = insert("SELECT CAST(1 AS INT) AS value", SaveMode::Append)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("does not exist"), "{err}");

    session
        .execute_command(&save_table(
            t,
            "SELECT CAST(1 AS INT) AS value",
            TableSaveMethod::SaveAsTable,
            SaveMode::ErrorIfExists,
        ))
        .await
        .expect("create");

    // Nome de coluna diferente: insertInto usa posição.
    insert("SELECT CAST(2 AS INT) AS other", SaveMode::Append)
        .await
        .expect("positional append");
    assert_eq!(values(&session, t).await, [1, 2]);

    insert("SELECT CAST(7 AS INT) AS other", SaveMode::Overwrite)
        .await
        .expect("overwrite");
    assert_eq!(values(&session, t).await, [7]);

    let err = insert(
        "SELECT CAST(1 AS INT) AS a, CAST(2 AS INT) AS b",
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("columns"), "{err}");
}

#[tokio::test]
async fn table_writes_reject_unsupported_settings() {
    let session = ConnectSession::new();
    let mut cmd = save_table(
        "t_opts",
        "SELECT 1 AS value",
        TableSaveMethod::SaveAsTable,
        SaveMode::Overwrite,
    );
    if let Some(proto::command::CommandType::WriteOperation(w)) = cmd.command_type.as_mut() {
        w.partitioning_columns.push("value".into());
    }
    assert!(session.execute_command(&cmd).await.is_err());
    let err = session
        .execute_command(&save_table(
            "db.t",
            "SELECT 1 AS value",
            TableSaveMethod::SaveAsTable,
            SaveMode::Overwrite,
        ))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unqualified"), "{err}");
}

async fn query_rows(session: &ConnectSession, query: &str) -> Vec<String> {
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
        .expect("query");
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format")
        .to_string()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn table_writes_follow_ansi_store_assignment() {
    let session = ConnectSession::new();
    let t = "ansi_store_assignment";
    let write = |q: &'static str, method, mode| {
        let command = save_table(t, q, method, mode);
        let session = &session;
        async move { session.execute_command(&command).await }
    };
    write(
        "SELECT CAST(1 AS INT) AS value",
        TableSaveMethod::SaveAsTable,
        SaveMode::ErrorIfExists,
    )
    .await
    .expect("create");

    // BIGINT -> INT dentro do intervalo converte; overflow falha (ANSI).
    write(
        "SELECT CAST(2 AS BIGINT) AS x",
        TableSaveMethod::InsertInto,
        SaveMode::Append,
    )
    .await
    .expect("bigint fits int");
    assert_eq!(values(&session, t).await, [1, 2]);
    let overflow = write(
        "SELECT CAST(3000000000 AS BIGINT) AS x",
        TableSaveMethod::InsertInto,
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(overflow.to_string().contains("CAST_OVERFLOW"), "{overflow}");

    // STRING -> INT é proibido na política ANSI.
    let unsafe_cast = write(
        "SELECT 'a' AS x",
        TableSaveMethod::InsertInto,
        SaveMode::Append,
    )
    .await
    .unwrap_err();
    assert!(
        unsafe_cast.to_string().contains("CANNOT_SAFELY_CAST"),
        "{unsafe_cast}"
    );
    assert_eq!(values(&session, t).await, [1, 2]);
}

#[tokio::test]
async fn save_as_table_append_resolves_by_name_and_creates_nullable_columns() {
    let session = ConnectSession::new();
    let t = "save_as_table_by_name";
    let write = |q: &'static str, mode| {
        let command = save_table(t, q, TableSaveMethod::SaveAsTable, mode);
        let session = &session;
        async move { session.execute_command(&command).await }
    };
    // Colunas literais não nulas: a tabela criada deve aceitar NULL depois.
    write(
        "SELECT CAST(1 AS INT) AS a, 'x' AS b",
        SaveMode::ErrorIfExists,
    )
    .await
    .expect("create");
    write("SELECT 'y' AS B, CAST(2 AS INT) AS A", SaveMode::Append)
        .await
        .expect("append by case-insensitive name");
    write(
        "SELECT CAST(NULL AS INT) AS a, CAST(NULL AS STRING) AS b",
        SaveMode::Append,
    )
    .await
    .expect("nullable columns");
    assert_eq!(
        query_rows(
            &session,
            &format!("SELECT a, b FROM {t} ORDER BY a NULLS LAST")
        )
        .await,
        [
            "+---+---+",
            "| a | b |",
            "+---+---+",
            "| 1 | x |",
            "| 2 | y |",
            "|   |   |",
            "+---+---+",
        ]
    );
    let missing = write("SELECT CAST(1 AS INT) AS a, 'z' AS c", SaveMode::Append)
        .await
        .unwrap_err();
    assert!(
        missing.to_string().contains("CANNOT_FIND_DATA"),
        "{missing}"
    );
}
