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

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn hash_repartition(input: proto::Relation, key: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::RepartitionByExpression(Box::new(
            proto::RepartitionByExpression {
                input: Some(Box::new(input)),
                partition_exprs: vec![attribute(key)],
                num_partitions: Some(8),
            },
        ))),
    }
}

fn partition_by_key(partitions: &[Vec<String>], key: &str) -> HashMap<Value, usize> {
    let mut locations = HashMap::new();
    for (partition, rows) in partitions.iter().enumerate() {
        for row in rows {
            let row: Value = serde_json::from_str(row).expect("partition output should be JSON");
            let value = row.get(key).expect("key field should be present").clone();
            if let Some(previous) = locations.insert(value.clone(), partition) {
                assert_eq!(previous, partition, "equal Spark keys must hash together");
            }
        }
    }
    locations
}

async fn execute_hash_partition(session: &ConnectSession, key: &str) -> Vec<Vec<String>> {
    let input = sql_relation("SELECT id, text_key FROM repartition_hash_input");
    let relation = hash_repartition(input, key);
    session
        .execute_plan_json_partitions(&proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        })
        .await
        .expect("hash repartition should preserve its output partitions")
}

#[tokio::test]
async fn repartition_by_expression_hashes_integer_string_and_null_keys() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text_key", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 1, 2, 2, 3, 3, 4, 4])),
            Arc::new(StringArray::from(vec![
                Some("alpha"),
                Some("alpha"),
                None,
                None,
                Some("beta"),
                Some("beta"),
                Some("gamma"),
                Some("gamma"),
            ])),
        ],
    )
    .expect("input batch should be valid");
    session
        .register_batch("repartition_hash_input", batch)
        .expect("register input batch");

    let integer_partitions = execute_hash_partition(&session, "id").await;
    assert_eq!(integer_partitions.len(), 8);
    let integer_locations = partition_by_key(&integer_partitions, "id");
    assert_eq!(integer_locations.len(), 4);

    let string_partitions = execute_hash_partition(&session, "text_key").await;
    assert_eq!(string_partitions.len(), 8);
    let string_locations = partition_by_key(&string_partitions, "text_key");
    assert_eq!(string_locations.len(), 4);
    assert!(string_locations.contains_key(&Value::Null));
    assert!(string_locations.contains_key(&Value::String("alpha".to_owned())));
}
