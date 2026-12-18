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

#[tokio::test]
async fn lazy_checkpoint_and_schema_analysis_do_not_invoke_python_workers() {
    let session = ConnectSession::new();
    let directory = TempCheckpointDirectory::new();
    session.set_checkpoint_directory(&directory.0).unwrap();
    let output_type = proto::DataType {
        kind: Some(proto::data_type::Kind::Struct(proto::data_type::Struct {
            fields: vec![proto::data_type::StructField {
                name: "v".into(),
                data_type: Some(proto::DataType {
                    kind: Some(proto::data_type::Kind::Binary(
                        proto::data_type::Binary::default(),
                    )),
                }),
                nullable: true,
                metadata: None,
            }],
            type_variation_reference: 0,
        })),
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::MapPartitions(Box::new(
            proto::MapPartitions {
                input: Some(Box::new(sql_relation("SELECT 1 AS v"))),
                func: Some(proto::CommonInlineUserDefinedFunction {
                    function_name: "must_not_execute".into(),
                    deterministic: true,
                    arguments: vec![],
                    is_distinct: false,
                    function: Some(
                        proto::common_inline_user_defined_function::Function::PythonUdf(
                            proto::PythonUdf {
                                output_type: Some(output_type),
                                eval_type: 205,
                                command: b"invalid-pickle-do-not-run".to_vec(),
                                python_ver: "3.12".into(),
                                additional_includes: vec![],
                            },
                        ),
                    ),
                }),
                is_barrier: Some(false),
                profile_id: None,
            },
        ))),
    };
    for local in [false, true] {
        let remote = session
            .checkpoint_relation(&proto::CheckpointCommand {
                relation: Some(relation.clone()),
                local,
                eager: false,
                storage_level: None,
            })
            .await
            .expect("lazy registration must not execute an invalid callback");
        let key = format!("spark.rust.checkpoint.{}.status", remote.relation_id);
        let status: serde_json::Value =
            serde_json::from_str(&session.checkpoint_config_value(&key).unwrap().unwrap()).unwrap();
        assert_eq!(status["materialized"], false);
        let schema = session
            .analyze_plan_schema(&root_plan(cached_remote_relation(remote.relation_id)))
            .await
            .unwrap();
        assert_eq!(schema.field(0).name(), "v");
        let status: serde_json::Value =
            serde_json::from_str(&session.checkpoint_config_value(&key).unwrap().unwrap()).unwrap();
        assert_eq!(
            status["materialized"], false,
            "schema analysis is not an action"
        );
    }
    assert_eq!(std::fs::read_dir(&directory.0).unwrap().count(), 0);
}

#[tokio::test]
async fn disk_only_cache_reuses_snapshot_and_unpersist_recomputes() {
    let session = ConnectSession::new();
    let relation = sql_relation("SELECT random() AS value");
    let level = proto::StorageLevel {
        use_disk: true,
        use_memory: false,
        use_off_heap: false,
        deserialized: false,
        replication: 1,
    };
    assert_eq!(
        session
            .persist_relation(&relation, Some(&level))
            .await
            .unwrap(),
        level
    );
    let first = collect_floats(&execute_relation(&session, relation.clone()).await);
    assert_eq!(
        collect_floats(&execute_relation(&session, relation.clone()).await),
        first
    );
    assert_eq!(session.get_storage_level(&relation).unwrap(), level);
    session.unpersist_relation(&relation).unwrap();
    assert_ne!(
        collect_floats(&execute_relation(&session, relation).await),
        first
    );
}

#[tokio::test]
async fn memory_and_disk_cache_spills_past_row_budget_without_reexecuting_source() {
    let session = ConnectSession::new();
    // Native memory cache has a 1,000,000-row budget. This dataset is small
    // in bytes but crosses that boundary and must spill instead of failing.
    let relation = sql_relation("SELECT random() AS value, id FROM range(1000001)");
    let level = proto::StorageLevel {
        use_disk: true,
        use_memory: true,
        use_off_heap: false,
        deserialized: false,
        replication: 1,
    };
    session
        .persist_relation(&relation, Some(&level))
        .await
        .unwrap();
    // Parallel Arrow partition scans do not promise row order. Compare each
    // random value by the stable range ID so reordering cannot masquerade as
    // recomputation, and duplicates/missing rows are still detected.
    let keyed = |batches: Vec<RecordBatch>| {
        let mut values = Vec::new();
        for batch in batches {
            let random = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Float64Array>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap();
            values.extend(
                (0..batch.num_rows()).map(|row| (ids.value(row), random.value(row).to_bits())),
            );
        }
        values.sort_unstable_by_key(|(id, _)| *id);
        values
    };
    let first = keyed(execute_relation(&session, relation.clone()).await);
    assert_eq!(first.len(), 1_000_001);
    for (id, (actual, _)) in first.iter().enumerate() {
        assert_eq!(*actual, id as i64);
    }
    let reused = keyed(execute_relation(&session, relation.clone()).await);
    assert_eq!(reused.len(), first.len());
    for (expected, actual) in first.iter().zip(reused.iter()) {
        assert_eq!(
            actual, expected,
            "spilled cache changed value or ID for row {}",
            expected.0
        );
    }
    session.unpersist_relation(&relation).unwrap();
}
