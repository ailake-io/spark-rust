use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn alias_relation(input: proto::Relation, alias: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::SubqueryAlias(Box::new(
            proto::SubqueryAlias {
                input: Some(Box::new(input)),
                alias: alias.to_owned(),
                qualifier: Vec::new(),
            },
        ))),
    }
}

fn local_relation(key_name: &str, label_name: &str, label: &str) -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![
        Field::new(key_name, DataType::Int32, false),
        Field::new(label_name, DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1])) as _,
            Arc::new(StringArray::from(vec![label])) as _,
        ],
    )
    .expect("local join input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local join input");
        writer.finish().expect("finish local join input");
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

fn local_bigint_relation(key_name: &str, label_name: &str, label: &str) -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![
        Field::new(key_name, DataType::Int64, false),
        Field::new(label_name, DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])) as _,
            Arc::new(StringArray::from(vec![label])) as _,
        ],
    )
    .expect("local bigint join input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local bigint join input");
        writer.finish().expect("finish local bigint join input");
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

fn join_using_plan(left: proto::Relation, right: proto::Relation, key: &str) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Join(Box::new(proto::Join {
                left: Some(Box::new(left)),
                right: Some(Box::new(right)),
                join_condition: None,
                join_type: 1,
                using_columns: vec![key.to_owned()],
                join_data_type: None,
            }))),
        })),
    }
}

fn using_join_plan() -> proto::Plan {
    let left = alias_relation(local_relation("ID", "left_label", "left"), "l");
    let right = alias_relation(local_relation("id", "right_label", "right"), "r");
    join_using_plan(left, right, "id")
}

fn string_at(array: &dyn Array, row: usize) -> &str {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        values.value(row)
    } else {
        array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("label should remain STRING")
            .value(row)
    }
}

#[tokio::test]
async fn using_join_resolves_each_side_with_spark_case_sensitivity() {
    let session = ConnectSession::new();
    let insensitive = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(using_join_plan()),
            ..Default::default()
        })
        .await
        .expect("default case-insensitive Spark resolver should match ID to id");

    assert_eq!(
        insensitive
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        1
    );
    let batch = &insensitive[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["ID", "left_label", "right_label"]
    );
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        1
    );
    assert_eq!(string_at(batch.column(1).as_ref(), 0), "left");
    assert_eq!(string_at(batch.column(2).as_ref(), 0), "right");

    session
        .sql_session()
        .set_spark_config("spark.sql.caseSensitive", "true")
        .expect("case-sensitive mode should be configurable");
    let error = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(using_join_plan()),
            ..Default::default()
        })
        .await
        .expect_err("case-sensitive Spark resolver should not match ID to id");
    assert!(
        error
            .to_string()
            .contains("[UNRESOLVED_USING_COLUMN_FOR_JOIN] USING column `id` cannot be resolved on the left side of the join.")
    );
}

#[tokio::test]
async fn using_join_widens_int_and_bigint_keys_to_bigint() {
    let left = local_relation("id", "left_label", "left");
    let right = local_bigint_relation("id", "right_label", "right");
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(join_using_plan(left, right, "id")),
            ..Default::default()
        })
        .await
        .expect("Spark USING join should widen INT and BIGINT keys");

    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "id");
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("common join key should be BIGINT")
            .value(0),
        1
    );
    assert_eq!(string_at(batch.column(1).as_ref(), 0), "left");
    assert_eq!(string_at(batch.column(2).as_ref(), 0), "right");
}

#[tokio::test]
async fn using_join_internal_key_alias_avoids_user_column_names() {
    let left = local_relation("id", "__spark_connect_join_key_0", "user-column");
    let right = local_relation("id", "right_label", "right");
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(join_using_plan(left, right, "id")),
            ..Default::default()
        })
        .await
        .expect("internal join key alias should not collide with user fields");

    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["id", "__spark_connect_join_key_0", "right_label"]
    );
    assert_eq!(string_at(batch.column(1).as_ref(), 0), "user-column");
    assert_eq!(string_at(batch.column(2).as_ref(), 0), "right");
}
