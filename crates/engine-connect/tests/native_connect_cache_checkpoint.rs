use datafusion::arrow::array::Array;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn root_plan(relation: proto::Relation) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    }
}

async fn execute_relation(session: &ConnectSession, relation: proto::Relation) -> Vec<RecordBatch> {
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_plan(relation)),
            ..Default::default()
        })
        .await
        .expect("Connect relation should execute")
}

fn collect_floats(batches: &[RecordBatch]) -> Vec<f64> {
    batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Float64Array>()
                .expect("random value should be DOUBLE");
            (0..batch.num_rows())
                .map(|row| values.value(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn cached_remote_relation(relation_id: String) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::CachedRemoteRelation(
            proto::CachedRemoteRelation { relation_id },
        )),
    }
}

struct TempCheckpointDirectory(PathBuf);

impl TempCheckpointDirectory {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after Unix epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!("spark-rust-checkpoint-test-{nonce}"));
        std::fs::create_dir_all(&path).expect("temporary checkpoint directory should be created");
        Self(path)
    }
}

impl Drop for TempCheckpointDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn persist_materializes_on_first_read_reuses_cache_and_unpersist_discards_it() {
    let session = ConnectSession::new();
    let relation = sql_relation("SELECT random() AS value");

    let level = session
        .persist_relation(&relation, None)
        .await
        .expect("relation should persist");
    assert!(level.use_memory);
    assert_eq!(session.get_storage_level(&relation).unwrap(), level);

    let first = collect_floats(&execute_relation(&session, relation.clone()).await);
    let reused = collect_floats(&execute_relation(&session, relation.clone()).await);
    assert_eq!(first.len(), 1);
    assert_eq!(
        reused, first,
        "cached read should reuse the materialized value"
    );

    session
        .unpersist_relation(&relation)
        .expect("cached relation should unpersist");
    let none = session.get_storage_level(&relation).unwrap();
    assert!(!none.use_memory);
    assert!(!none.use_disk);

    let recomputed = collect_floats(&execute_relation(&session, relation).await);
    assert_eq!(recomputed.len(), 1);
    assert_ne!(recomputed, first, "unpersist should allow recomputation");
}

#[tokio::test]
async fn local_eager_checkpoint_returns_reusable_cached_remote_relation() {
    let session = ConnectSession::new();
    let relation = sql_relation("SELECT random() AS value");
    let checkpoint = session
        .checkpoint_relation(&proto::CheckpointCommand {
            relation: Some(relation),
            local: true,
            eager: true,
            storage_level: None,
        })
        .await
        .expect("local checkpoint should materialize");
    let remote = cached_remote_relation(checkpoint.relation_id.clone());

    let first = collect_floats(&execute_relation(&session, remote.clone()).await);
    let reused = collect_floats(&execute_relation(&session, remote).await);
    assert_eq!(first.len(), 1);
    assert_eq!(
        reused, first,
        "local checkpoint should reuse materialized data"
    );
}

#[tokio::test]
async fn reliable_checkpoint_writes_arrow_data_and_can_be_reused() {
    let directory = TempCheckpointDirectory::new();
    let session = ConnectSession::new();
    session
        .set_checkpoint_directory(&directory.0)
        .expect("checkpoint directory should be configurable");
    let checkpoint = session
        .checkpoint_relation(&proto::CheckpointCommand {
            relation: Some(sql_relation("SELECT random() AS value")),
            local: false,
            eager: true,
            storage_level: None,
        })
        .await
        .expect("reliable checkpoint should be written eagerly");

    let checkpoint_dirs = std::fs::read_dir(&directory.0)
        .expect("checkpoint root should be readable")
        .map(|entry| entry.expect("checkpoint entry should be readable").path())
        .collect::<Vec<_>>();
    assert_eq!(checkpoint_dirs.len(), 1);
    let checkpoint_dir = &checkpoint_dirs[0];
    assert!(checkpoint_dir.join("data.arrow").is_file());
    assert!(checkpoint_dir.join("_SUCCESS").is_file());

    let remote = cached_remote_relation(checkpoint.relation_id);
    let first = collect_floats(&execute_relation(&session, remote.clone()).await);
    let reused = collect_floats(&execute_relation(&session, remote).await);
    assert_eq!(first.len(), 1);
    assert_eq!(
        reused, first,
        "reliable checkpoint should read the written data"
    );
}
