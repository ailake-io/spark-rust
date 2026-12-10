use datafusion::arrow::array::Int32Array;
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

fn write_command(
    table: &str,
    query: &str,
    mode: proto::write_operation_v2::Mode,
) -> proto::Command {
    proto::Command {
        command_type: Some(proto::command::CommandType::WriteOperationV2(
            proto::WriteOperationV2 {
                input: Some(sql_relation(query)),
                table_name: table.to_owned(),
                provider: None,
                partitioning_columns: Vec::new(),
                options: Default::default(),
                table_properties: Default::default(),
                mode: mode as i32,
                overwrite_condition: None,
                clustering_columns: Vec::new(),
                with_schema_evolution: false,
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
        .expect("read session-memory table");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT column")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn writer_v2_create_append_and_create_or_replace_work_for_session_memory() {
    let session = ConnectSession::new();
    let table = "writer_v2_memory_audit";

    session
        .execute_command(&write_command(
            table,
            "SELECT CAST(1 AS INT) AS value",
            proto::write_operation_v2::Mode::Create,
        ))
        .await
        .expect("create memory table");
    assert_eq!(values(&session, table).await, [1]);

    session
        .execute_command(&write_command(
            table,
            "SELECT CAST(2 AS INT) AS value",
            proto::write_operation_v2::Mode::Append,
        ))
        .await
        .expect("append matching schema");
    assert_eq!(values(&session, table).await, [1, 2]);

    session
        .execute_command(&write_command(
            table,
            "SELECT CAST(3 AS INT) AS value",
            proto::write_operation_v2::Mode::CreateOrReplace,
        ))
        .await
        .expect("replace memory table");
    assert_eq!(values(&session, table).await, [3]);
}

#[tokio::test]
async fn writer_v2_create_and_append_enforce_table_existence_and_schema() {
    let session = ConnectSession::new();
    let table = "writer_v2_memory_constraints";

    session
        .execute_command(&write_command(
            table,
            "SELECT CAST(1 AS INT) AS value",
            proto::write_operation_v2::Mode::Create,
        ))
        .await
        .expect("create memory table");

    let duplicate_create = session
        .execute_command(&write_command(
            table,
            "SELECT CAST(2 AS INT) AS value",
            proto::write_operation_v2::Mode::Create,
        ))
        .await;
    assert!(
        duplicate_create.is_err(),
        "create must reject an existing table"
    );

    let schema_mismatch = session
        .execute_command(&write_command(
            table,
            "SELECT CAST('two' AS STRING) AS value",
            proto::write_operation_v2::Mode::Append,
        ))
        .await;
    assert!(
        schema_mismatch.is_err(),
        "append must require an exact schema"
    );
    assert_eq!(values(&session, table).await, [1]);
}

#[tokio::test]
async fn writer_v2_replace_requires_existing_session_memory_table() {
    let session = ConnectSession::new();
    let table = "writer_v2_memory_replace";
    let missing = session
        .execute_command(&write_command(
            table,
            "SELECT CAST(1 AS INT) AS value",
            proto::write_operation_v2::Mode::Replace,
        ))
        .await
        .expect_err("replace of missing table");
    assert!(missing.to_string().contains("does not exist"), "{missing}");

    for (query, mode) in [
        (
            "SELECT CAST(1 AS INT) AS value",
            proto::write_operation_v2::Mode::Create,
        ),
        (
            "SELECT CAST(4 AS INT) AS value",
            proto::write_operation_v2::Mode::Replace,
        ),
    ] {
        session
            .execute_command(&write_command(table, query, mode))
            .await
            .expect("write");
    }
    assert_eq!(values(&session, table).await, [4]);
}
