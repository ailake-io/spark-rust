use datafusion::arrow::array::{Array, Int32Array};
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

fn limit_plan(limit: i32) -> proto::Plan {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Limit(Box::new(proto::Limit {
            input: Some(Box::new(sql_relation(
                "SELECT * FROM VALUES (10), (20), (30) AS t(value)",
            ))),
            limit,
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    }
}

async fn execute_limit(
    limit: i32,
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, String> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(limit_plan(limit)),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

fn values(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("DataFrame.limit should preserve INT")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn dataframe_limit_handles_zero_smaller_and_larger_bounds() {
    let zero = execute_limit(0).await.expect("limit(0) should execute");
    assert_eq!(zero.iter().map(|batch| batch.num_rows()).sum::<usize>(), 0);

    let smaller = execute_limit(2)
        .await
        .expect("limit below input row count should execute");
    let smaller_values = values(&smaller);
    assert_eq!(smaller_values.len(), 2);
    assert!(
        smaller_values
            .iter()
            .all(|value| [10, 20, 30].contains(value))
    );

    let larger = execute_limit(10)
        .await
        .expect("limit above input row count should execute");
    let mut larger_values = values(&larger);
    larger_values.sort_unstable();
    assert_eq!(larger_values, [10, 20, 30]);
}

#[tokio::test]
async fn dataframe_limit_rejects_negative_bounds() {
    let error = execute_limit(-1)
        .await
        .expect_err("negative DataFrame.limit should fail");
    assert!(error.contains("negative limit -1"), "{error}");
}
