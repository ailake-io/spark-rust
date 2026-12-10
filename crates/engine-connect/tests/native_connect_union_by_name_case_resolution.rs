use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn local_int_relation(column_name: &str, value: i32) -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new(
        column_name,
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![value])) as _],
    )
    .expect("local union input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local union input");
        writer.finish().expect("finish local union input");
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

fn union_by_name_plan() -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::SetOp(Box::new(
                proto::SetOperation {
                    left_input: Some(Box::new(local_int_relation("ID", 1))),
                    right_input: Some(Box::new(local_int_relation("id", 2))),
                    set_op_type: 2,
                    is_all: Some(true),
                    by_name: Some(true),
                    allow_missing_columns: Some(true),
                },
            ))),
        })),
    }
}

async fn execute(session: &ConnectSession) -> Vec<RecordBatch> {
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(union_by_name_plan()),
            ..Default::default()
        })
        .await
        .expect("unionByName with allowMissingColumns should execute")
}

fn field_names(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[tokio::test]
async fn union_by_name_resolves_case_variants_and_preserves_exact_field_names() {
    let session = ConnectSession::new();
    let insensitive = execute(&session).await;
    let mut insensitive_values = Vec::new();
    for batch in &insensitive {
        assert_eq!(field_names(batch), ["ID"]);
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("case-insensitive match should preserve INT");
        for row in 0..batch.num_rows() {
            insensitive_values.push(values.value(row));
        }
    }
    insensitive_values.sort_unstable();
    assert_eq!(insensitive_values, [1, 2]);

    session
        .sql_session()
        .set_spark_config("spark.sql.caseSensitive", "true")
        .expect("case-sensitive mode should be configurable");
    let sensitive = execute(&session).await;
    let mut rows = Vec::new();
    for batch in &sensitive {
        assert_eq!(field_names(batch), ["ID", "id"]);
        let upper = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("left field should remain INT");
        let lower = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("right field should remain INT");
        for row in 0..batch.num_rows() {
            rows.push((
                (!upper.is_null(row)).then(|| upper.value(row)),
                (!lower.is_null(row)).then(|| lower.value(row)),
            ));
        }
    }
    rows.sort_unstable();
    assert_eq!(rows, [(None, Some(2)), (Some(1), None)]);
}
