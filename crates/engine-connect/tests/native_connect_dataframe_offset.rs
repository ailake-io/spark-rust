use datafusion::arrow::array::Int32Array;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};

fn offset_relation(query: &str, offset: i32) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Offset(Box::new(proto::Offset {
            input: Some(Box::new(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                    query: query.to_owned(),
                    ..Default::default()
                })),
            })),
            offset,
        }))),
    }
}

async fn execute_offset(offset: i32) -> Result<Vec<RecordBatch>, engine_connect::ConnectError> {
    let relation = offset_relation(
        "SELECT id FROM (\
             SELECT CAST(1 AS INT) AS id UNION ALL \
             SELECT CAST(2 AS INT) AS id UNION ALL \
             SELECT CAST(3 AS INT) AS id\
         ) AS ordered_rows ORDER BY id",
        offset,
    );
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
}

fn collect_ids(batches: &[RecordBatch]) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("offset must preserve the input INT column")
                .values()
                .iter()
                .copied()
        })
        .collect()
}

#[tokio::test]
async fn connect_dataframe_offset_skips_rows_and_handles_boundaries() {
    // PySpark 4.3 documents offset(num) as skipping the first num rows; its
    // reference examples cover offset(1) and an offset larger than the input.
    assert_eq!(collect_ids(&execute_offset(0).await.unwrap()), [1, 2, 3]);
    assert_eq!(collect_ids(&execute_offset(1).await.unwrap()), [2, 3]);
    assert!(collect_ids(&execute_offset(3).await.unwrap()).is_empty());
    assert!(collect_ids(&execute_offset(10).await.unwrap()).is_empty());
}
