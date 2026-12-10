use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use serde_json::Value;
use std::sync::Arc;

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn direct_partition_id(child: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::DirectShufflePartitionId(
            Box::new(proto::expression::DirectShufflePartitionId {
                child: Some(Box::new(child)),
            }),
        )),
    }
}

fn repartition_by_id(input: proto::Relation, child: proto::Expression) -> proto::Relation {
    repartition_by_id_with_count(input, child, 3)
}

fn repartition_by_id_with_count(
    input: proto::Relation,
    child: proto::Expression,
    num_partitions: i32,
) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::RepartitionByExpression(Box::new(
            proto::RepartitionByExpression {
                input: Some(Box::new(input)),
                partition_exprs: vec![direct_partition_id(child)],
                num_partitions: Some(num_partitions),
            },
        ))),
    }
}

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

#[tokio::test]
async fn repartition_by_id_uses_nonnegative_modulo_and_routes_null_to_zero() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, false),
        Field::new("partition_id", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from((0_i64..13).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(vec![
                Some(0),
                Some(1),
                Some(2),
                Some(3),
                Some(-1),
                Some(-2),
                None,
                Some(i64::MAX),
                Some(i64::MIN),
                Some(-3),
                Some(6),
                Some(100),
                Some(-100),
            ])),
        ],
    )
    .expect("input batch should be valid");
    session
        .register_batch("repartition_by_id_input", batch)
        .expect("register input batch");

    let relation = repartition_by_id(
        sql_relation("SELECT value, partition_id FROM repartition_by_id_input"),
        attribute("partition_id"),
    );
    let partitions = session
        .execute_plan_json_partitions(&proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        })
        .await
        .expect("repartitionById should route rows to explicit partitions");
    assert_eq!(partitions.len(), 3);

    let actual = partitions
        .iter()
        .enumerate()
        .flat_map(|(partition, rows)| {
            rows.iter().map(move |row| {
                let row: Value = serde_json::from_str(row).expect("row should be JSON");
                (
                    row["value"].as_i64().expect("value should be an integer"),
                    partition,
                )
            })
        })
        .collect::<Vec<_>>();
    let mut actual = actual;
    actual.sort_unstable();
    assert_eq!(
        actual,
        vec![
            (0, 0),
            (1, 1),
            (2, 2),
            (3, 0),
            (4, 2),
            (5, 1),
            (6, 0),
            (7, 1),
            (8, 1),
            (9, 0),
            (10, 0),
            (11, 1),
            (12, 2)
        ]
    );
}

#[tokio::test]
async fn repartition_by_id_rejects_non_integral_partition_columns() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, false),
        Field::new("partition_id", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["1"])),
        ],
    )
    .expect("input batch should be valid");
    session
        .register_batch("repartition_by_id_string_input", batch)
        .expect("register input batch");

    let relation = repartition_by_id(
        sql_relation("SELECT value, partition_id FROM repartition_by_id_string_input"),
        attribute("partition_id"),
    );
    let error = session
        .execute_plan_json_partitions(&proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        })
        .await
        .expect_err("string partition IDs should fail validation");
    assert!(
        error
            .to_string()
            .contains("requires an integral partition ID")
    );
}

#[tokio::test]
async fn repartition_by_id_rejects_a_nonpositive_partition_count() {
    let session = ConnectSession::new();
    let relation = repartition_by_id_with_count(
        sql_relation("SELECT 1 AS partition_id"),
        attribute("partition_id"),
        0,
    );
    let error = session
        .execute_plan_json_partitions(&proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        })
        .await
        .expect_err("zero partitions should fail validation");
    assert!(
        error
            .to_string()
            .contains("partition count must be positive")
    );
}
