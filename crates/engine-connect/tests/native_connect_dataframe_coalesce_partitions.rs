use datafusion::arrow::array::Int32Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use serde_json::Value;
use std::sync::Arc;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn ordered_local_relation() -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from((0..8).collect::<Vec<_>>())) as _],
    )
    .expect("ordered local input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input");
        writer.write(&batch).expect("write local input");
        writer.finish().expect("finish local input");
    }
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(data),
                schema: None,
            },
        )),
    }
}

fn repartition(input: proto::Relation, num_partitions: i32, shuffle: bool) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Repartition(Box::new(
            proto::Repartition {
                input: Some(Box::new(input)),
                num_partitions,
                shuffle: Some(shuffle),
            },
        ))),
    }
}

async fn execute_partitions(
    session: &ConnectSession,
    relation: proto::Relation,
) -> Result<Vec<Vec<String>>, engine_connect::ConnectError> {
    session
        .execute_plan_json_partitions(&proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        })
        .await
}

fn row_ids(partition: &[String]) -> Vec<i64> {
    partition
        .iter()
        .map(|row| {
            let row: Value = serde_json::from_str(row).expect("partition row should be JSON");
            row["id"].as_i64().expect("id should be an integer")
        })
        .collect()
}

#[tokio::test]
async fn coalesce_reduces_partitions_and_preserves_partition_and_row_order() {
    let session = ConnectSession::new();
    let input = ordered_local_relation();
    let four_partitions = repartition(input, 4, true);
    let coalesced = repartition(four_partitions, 2, false);

    let partitions = execute_partitions(&session, coalesced)
        .await
        .expect("coalesce should reduce the repartitioned relation");
    assert_eq!(partitions.len(), 2);
    assert_eq!(row_ids(&partitions[0]), [0, 4, 1, 5]);
    assert_eq!(row_ids(&partitions[1]), [2, 6, 3, 7]);
    let all_ids = partitions
        .iter()
        .flat_map(|partition| row_ids(partition))
        .collect::<Vec<_>>();
    let mut sorted_ids = all_ids.clone();
    sorted_ids.sort_unstable();
    assert_eq!(sorted_ids, (0_i64..8).collect::<Vec<_>>());
}

#[tokio::test]
async fn coalesce_rejects_zero_or_negative_partition_counts() {
    let session = ConnectSession::new();
    let input = sql_relation("SELECT CAST(1 AS INT) AS id");
    for count in [0, -1] {
        let error = execute_partitions(&session, repartition(input.clone(), count, false))
            .await
            .expect_err("coalesce requires a positive partition count");
        assert!(
            error
                .to_string()
                .contains("Repartition partition count must be positive")
        );
    }
}
