use engine_connect::{proto, ConnectSession};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn is_empty_probe(query: &str) -> proto::Plan {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(query))),
                expressions: Vec::new(),
            },
        ))),
    };
    let limit = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Limit(Box::new(proto::Limit {
            input: Some(Box::new(project)),
            limit: 1,
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(limit)),
    }
}

async fn row_count(query: &str) -> usize {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(is_empty_probe(query)),
            ..Default::default()
        })
        .await
        .expect("empty-projection action should execute");
    batches.iter().map(|batch| batch.num_rows()).sum()
}

#[tokio::test]
async fn dataframe_is_empty_probe_keeps_rows_without_projected_columns() {
    assert_eq!(row_count("SELECT 1 AS value WHERE false").await, 0);
    assert_eq!(
        row_count("SELECT 1 AS value UNION ALL SELECT 2 AS value").await,
        1
    );
}
