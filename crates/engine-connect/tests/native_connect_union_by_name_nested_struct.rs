use datafusion::arrow::array::{Array, Int32Array, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn local_relation(
    schema: Arc<Schema>,
    columns: Vec<Arc<dyn datafusion::arrow::array::Array>>,
) -> proto::Relation {
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
        .expect("local union input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input");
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

fn left_relation() -> proto::Relation {
    let nested_fields = vec![Field::new("a", DataType::Int32, true)];
    let payload_fields = vec![
        Field::new(
            "nested",
            DataType::Struct(nested_fields.clone().into()),
            true,
        ),
        Field::new("label", DataType::Utf8, true),
    ];
    let nested = StructArray::new(
        nested_fields.into(),
        vec![Arc::new(Int32Array::from(vec![Some(1)]))],
        None,
    );
    let payload = StructArray::new(
        payload_fields.clone().into(),
        vec![
            Arc::new(nested),
            Arc::new(StringArray::from(vec![Some("left")])),
        ],
        None,
    );
    local_relation(
        Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(payload_fields.into()),
            false,
        )])),
        vec![Arc::new(payload)],
    )
}

fn right_relation() -> proto::Relation {
    let nested_fields = vec![
        Field::new("b", DataType::Utf8, true),
        Field::new("a", DataType::Int32, true),
    ];
    let payload_fields = vec![
        Field::new("label", DataType::Utf8, true),
        Field::new(
            "nested",
            DataType::Struct(nested_fields.clone().into()),
            true,
        ),
    ];
    let nested = StructArray::new(
        nested_fields.into(),
        vec![
            Arc::new(StringArray::from(vec![Some("bee")])),
            Arc::new(Int32Array::from(vec![Some(2)])),
        ],
        None,
    );
    let payload = StructArray::new(
        payload_fields.clone().into(),
        vec![
            Arc::new(StringArray::from(vec![Some("right")])),
            Arc::new(nested),
        ],
        None,
    );
    local_relation(
        Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(payload_fields.into()),
            false,
        )])),
        vec![Arc::new(payload)],
    )
}

#[tokio::test]
async fn union_by_name_recursively_aligns_struct_fields_and_fills_missing_fields() {
    let session = ConnectSession::new();
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::SetOp(Box::new(
                proto::SetOperation {
                    left_input: Some(Box::new(left_relation())),
                    right_input: Some(Box::new(right_relation())),
                    set_op_type: 2,
                    is_all: Some(true),
                    by_name: Some(true),
                    allow_missing_columns: Some(true),
                },
            ))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("nested unionByName should execute");

    let mut rows = Vec::new();
    for batch in &batches {
        let payload = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("output payload should remain a struct");
        assert_eq!(payload.fields().len(), 2);
        assert_eq!(payload.fields()[0].name(), "nested");
        assert_eq!(payload.fields()[1].name(), "label");

        let nested = payload
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("output nested field should remain a struct");
        assert_eq!(nested.fields().len(), 2);
        assert_eq!(nested.fields()[0].name(), "a");
        assert_eq!(nested.fields()[1].name(), "b");
        let a = nested
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("nested a should remain INT");
        let b = nested
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("nested b should remain STRING");
        let label = payload
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("label should remain STRING");
        for row in 0..batch.num_rows() {
            rows.push((
                label.value(row).to_owned(),
                a.value(row),
                (!b.is_null(row)).then(|| b.value(row).to_owned()),
            ));
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        [
            ("left".into(), 1, None),
            ("right".into(), 2, Some("bee".into()))
        ]
    );
}
