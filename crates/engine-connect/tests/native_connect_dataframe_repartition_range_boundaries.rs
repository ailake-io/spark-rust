use datafusion::arrow::array::{Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use serde_json::Value;
use std::collections::HashMap;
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

fn sort_order(name: &str, direction: i32, null_ordering: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::SortOrder(Box::new(
            proto::expression::SortOrder {
                child: Some(Box::new(attribute(name))),
                direction,
                null_ordering,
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

fn range_relation(
    input: proto::Relation,
    partition_exprs: Vec<proto::Expression>,
    num_partitions: i32,
) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::RepartitionByExpression(Box::new(
            proto::RepartitionByExpression {
                input: Some(Box::new(input)),
                partition_exprs,
                num_partitions: Some(num_partitions),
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

#[tokio::test]
async fn repartition_by_range_keeps_ties_together_and_places_nulls_first_by_default() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, true),
        Field::new("row_id", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![
                Some(4),
                None,
                Some(1),
                Some(1),
                Some(2),
                Some(3),
                Some(1),
                None,
                Some(5),
            ])),
            Arc::new(Int32Array::from((0..9).collect::<Vec<_>>())),
        ],
    )
    .expect("range input batch should be valid");
    session
        .register_batch("range_boundary_input", batch)
        .expect("register range input");

    let relation = range_relation(
        sql_relation("SELECT key, row_id FROM range_boundary_input"),
        vec![sort_order("key", 1, 0)],
        3,
    );
    let partitions = execute_partitions(&session, relation)
        .await
        .expect("range repartition should accept duplicate and NULL keys");
    assert_eq!(partitions.len(), 3);

    let mut key_partition = HashMap::<Option<i64>, usize>::new();
    let mut row_ids = Vec::new();
    for (partition, rows) in partitions.iter().enumerate() {
        for row in rows {
            let row: Value = serde_json::from_str(row).expect("partition output should be JSON");
            let key = row.get("key").expect("key field should be present");
            let key = key.as_i64();
            if let Some(previous_partition) = key_partition.insert(key, partition) {
                assert_eq!(
                    previous_partition, partition,
                    "equal range keys, including NULL, should stay together"
                );
            }
            row_ids.push(row["row_id"].as_i64().expect("row_id should be an integer"));
        }
    }
    row_ids.sort_unstable();
    assert_eq!(row_ids, (0_i64..9).collect::<Vec<_>>());
    assert!(
        key_partition[&None] <= key_partition[&Some(1)],
        "ascending range partitioning should place NULL before non-NULL keys by default"
    );
    assert!(key_partition[&Some(1)] <= key_partition[&Some(2)]);
    assert!(key_partition[&Some(2)] <= key_partition[&Some(3)]);
}

#[tokio::test]
async fn repartition_by_range_supports_one_partition() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("row_id", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("b"), None, Some("a")])),
            Arc::new(Int32Array::from(vec![0, 1, 2])),
        ],
    )
    .expect("range input batch should be valid");
    session
        .register_batch("range_single_partition_input", batch)
        .expect("register range input");

    let relation = range_relation(
        sql_relation("SELECT key, row_id FROM range_single_partition_input"),
        vec![sort_order("key", 2, 0)],
        1,
    );
    let partitions = execute_partitions(&session, relation)
        .await
        .expect("one range partition should be valid");
    assert_eq!(partitions.len(), 1);
    assert_eq!(partitions[0].len(), 3);
}

#[tokio::test]
async fn repartition_by_range_compacts_ranges_when_all_keys_are_equal() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("row_id", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![7; 6])),
            Arc::new(Int32Array::from((0..6).collect::<Vec<_>>())),
        ],
    )
    .expect("range input batch should be valid");
    session
        .register_batch("range_equal_keys_input", batch)
        .expect("register range input");

    let relation = range_relation(
        sql_relation("SELECT key, row_id FROM range_equal_keys_input"),
        vec![sort_order("key", 1, 0)],
        4,
    );
    let partitions = execute_partitions(&session, relation)
        .await
        .expect("range repartition should keep equal keys together");
    // Spark RangePartitioner keeps one upper partition when its only bound is
    // the maximum key, even though all rows route to the lower partition.
    assert_eq!(partitions.len(), 2);
    assert_eq!(partitions[0].len(), 6);
    assert!(partitions[1].is_empty());
}

#[tokio::test]
async fn repartition_by_range_rejects_invalid_counts_and_expression_types() {
    let session = ConnectSession::new();
    let input = sql_relation("SELECT 1 AS key");
    for count in [0, -1] {
        let error = execute_partitions(
            &session,
            range_relation(input.clone(), vec![sort_order("key", 1, 0)], count),
        )
        .await
        .expect_err("nonpositive partition counts should be rejected");
        assert!(
            error
                .to_string()
                .contains("partition count must be positive")
        );
    }

    let mixed_expressions = range_relation(
        input.clone(),
        vec![sort_order("key", 1, 0), attribute("key")],
        2,
    );
    let error = execute_partitions(&session, mixed_expressions)
        .await
        .expect_err("range repartition should reject non-SortOrder expressions");
    assert!(
        error
            .to_string()
            .contains("requires all partition expressions to be SortOrder")
    );

    let invalid_direction = range_relation(input, vec![sort_order("key", 3, 0)], 2);
    let error = execute_partitions(&session, invalid_direction)
        .await
        .expect_err("invalid sort directions should be rejected");
    assert!(
        error
            .to_string()
            .contains("invalid sort direction or null ordering")
    );

    let invalid_null_ordering = range_relation(
        sql_relation("SELECT 1 AS key"),
        vec![sort_order("key", 1, 3)],
        2,
    );
    let error = execute_partitions(&session, invalid_null_ordering)
        .await
        .expect_err("invalid null ordering should be rejected");
    assert!(
        error
            .to_string()
            .contains("invalid sort direction or null ordering")
    );
}
