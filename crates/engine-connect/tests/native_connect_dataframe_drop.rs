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

async fn drop_columns(query: &str, names: &[&str]) -> (Vec<String>, usize) {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Drop(Box::new(proto::Drop {
            input: Some(Box::new(sql_relation(query))),
            column_names: names.iter().map(|name| (*name).to_owned()).collect(),
            ..Default::default()
        }))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("DataFrame.drop should execute");

    let names = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let rows = batches.iter().map(|batch| batch.num_rows()).sum();
    (names, rows)
}

#[tokio::test]
async fn dataframe_drop_uses_literal_names_and_ignores_missing_columns() {
    let (columns, rows) =
        drop_columns("SELECT 1 AS `a.b`, 2 AS retained", &["a.b", "missing"]).await;

    assert_eq!(columns, ["retained"]);
    assert_eq!(rows, 1, "drop should preserve the source rows");
}
