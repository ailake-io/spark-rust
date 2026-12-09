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

fn renamed(input: proto::Relation, old_name: &str, new_name: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::WithColumnsRenamed(Box::new(
            proto::WithColumnsRenamed {
                input: Some(Box::new(input)),
                rename_columns_map: Default::default(),
                renames: vec![proto::with_columns_renamed::Rename {
                    col_name: old_name.to_owned(),
                    new_col_name: new_name.to_owned(),
                }],
            },
        ))),
    }
}

async fn execute(
    relation: proto::Relation,
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, engine_connect::ConnectError> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
}

#[tokio::test]
async fn dataframe_with_column_renamed_uses_case_insensitive_resolver_by_default() {
    let relation = renamed(
        sql_relation("SELECT CAST(3 AS INT) AS Name"),
        "name",
        "label",
    );
    let batches = execute(relation)
        .await
        .expect("Spark's default resolver matches column names without case");
    let batch = &batches[0];

    assert_eq!(batch.schema().field(0).name(), "label");
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("renaming must preserve the INT column type")
            .value(0),
        3
    );
}
