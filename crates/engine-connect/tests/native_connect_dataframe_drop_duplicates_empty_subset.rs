use datafusion::arrow::array::{Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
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

fn drop_duplicates_empty_subset(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(sql_relation(query))),
                column_names: Vec::new(),
                all_columns_as_keys: Some(false),
                within_watermark: Some(false),
            },
        ))),
    }
}

async fn execute(query: &str) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    execute_relation(drop_duplicates_empty_subset(query)).await
}

async fn execute_relation(
    relation: proto::Relation,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("dropDuplicates([]) should execute")
}

#[tokio::test]
async fn explicit_empty_subset_is_a_global_deduplication_key() {
    let batches = execute(
        "SELECT CAST(1 AS INT) AS id, 'one' AS label \
         UNION ALL SELECT CAST(2 AS INT), 'two'",
    )
    .await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    for batch in &batches {
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "label");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id should retain INT type");
        let labels = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("label should retain STRING type");
        assert!(ids.value(0) == 1 || ids.value(0) == 2);
        assert!(labels.value(0) == "one" || labels.value(0) == "two");
    }
}

fn local_relation_with_non_simple_column() -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ID weird-name",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2])) as _],
    )
    .expect("local dedup input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local dedup input");
        writer.finish().expect("finish local dedup input");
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

#[tokio::test]
async fn explicit_empty_subset_retains_global_aggregate_empty_input_behavior() {
    let batches =
        execute("SELECT CAST(NULL AS INT) AS id, CAST(NULL AS STRING) AS label WHERE FALSE").await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    for batch in &batches {
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "label");
        assert!(batch.column(0).is_null(0));
        assert!(batch.column(1).is_null(0));
    }
}

#[tokio::test]
async fn explicit_empty_subset_resolves_non_simple_field_names_exactly() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(local_relation_with_non_simple_column())),
                column_names: Vec::new(),
                all_columns_as_keys: Some(false),
                within_watermark: Some(false),
            },
        ))),
    };
    let batches = execute_relation(relation).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "ID weird-name");
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("field should retain INT type");
    assert!(values.value(0) == 1 || values.value(0) == 2);
}
