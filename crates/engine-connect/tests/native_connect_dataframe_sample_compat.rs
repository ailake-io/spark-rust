use datafusion::arrow::array::{Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn sampled_range_plan() -> proto::Plan {
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Range(proto::Range {
            start: Some(0),
            end: 20,
            step: 1,
            num_partitions: Some(4),
        })),
    };
    let sample = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sample(Box::new(proto::Sample {
            input: Some(Box::new(input)),
            lower_bound: 0.0,
            upper_bound: 0.5,
            with_replacement: Some(false),
            seed: Some(123),
            deterministic_order: false,
        }))),
    };

    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(sample)),
    }
}

fn local_int_relation(values: Vec<i32>) -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(values)) as _],
    )
    .expect("local sample input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local sample input");
        writer.finish().expect("finish local sample input");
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

fn deterministic_sample_plan(values: Vec<i32>) -> proto::Plan {
    let sample = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sample(Box::new(proto::Sample {
            input: Some(Box::new(local_int_relation(values))),
            lower_bound: 0.0,
            upper_bound: 0.5,
            with_replacement: Some(false),
            seed: Some(123),
            deterministic_order: true,
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(sample)),
    }
}

#[tokio::test]
async fn connect_dataframe_sample_uses_spark_sql_seed_per_partition() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(sampled_range_plan()),
            ..Default::default()
        })
        .await
        .expect("Connect Sample should execute");

    let mut values = Vec::new();
    for batch in &batches {
        assert_eq!(batch.schema().field(0).name(), "id");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("range output should remain BIGINT");
        values.extend((0..batch.num_rows()).map(|row| ids.value(row)));
    }
    values.sort_unstable();

    // Spark 4.3 SampleExec uses BernoulliCellSampler seeded with seed + the
    // input partition index, drawing once per row and accepting x in [0, 0.5).
    assert_eq!(values, [0, 3, 4, 5, 6, 8, 9, 10, 13, 14, 16, 17, 19]);
}

#[tokio::test]
async fn connect_sample_deterministic_order_sorts_the_input_before_sampling() {
    async fn sample(values: Vec<i32>) -> Vec<i32> {
        let batches = ConnectSession::new()
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(deterministic_sample_plan(values)),
                ..Default::default()
            })
            .await
            .expect("deterministic Sample should sort its input before sampling");
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("local sample input should remain INT")
                    .values()
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    let first = sample(vec![4, 1, 3, 0, 2]).await;
    let reordered = sample(vec![2, 4, 0, 3, 1]).await;
    assert!(!first.is_empty(), "seed should select some rows");
    assert_eq!(first, reordered);
}
