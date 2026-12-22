use engine_graph::{GraphError, VertexRDD};
use serde_json::Value;
use std::collections::BTreeMap;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "fixtures/vertex_rdd_index_identity_4_3_0.json"
    ))
    .unwrap()
}

fn pairs(value: &Value) -> Vec<(i64, i32)> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

fn base() -> VertexRDD<i32> {
    VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20), (3, 30)])).partitioned_by_hash(3)
}

#[test]
fn zip_joins_match_spark_for_shared_independent_and_different_indexes() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let left = base();
        let right = match label {
            "left_zip_same_index" | "inner_zip_same_index" => base()
                .filter(|id, _| id != 2)
                .map_values(|_, value| value + 1),
            "left_zip_independent_index" | "inner_zip_independent_index" => base(),
            "left_zip_different_index_set" | "inner_zip_different_index_set" => {
                VertexRDD::from_map(BTreeMap::from([(1, 10), (3, 30)])).partitioned_by_hash(3)
            }
            "left_zip_different_partition_count" | "inner_zip_different_partition_count" => {
                VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20), (3, 30)]))
                    .partitioned_by_hash(2)
            }
            _ => panic!("unknown reference case {label}"),
        };

        let result = if label.starts_with("left_zip") {
            left.left_zip_join(&right, |_, left, right| {
                *left + right.copied().unwrap_or_default()
            })
        } else {
            left.inner_zip_join(&right, |_, left, right| *left + *right)
        };

        if let Some(message) = row["message"].as_str() {
            let error = result.unwrap_err();
            assert_eq!(
                error,
                GraphError::VertexRddPartitionCountMismatch {
                    left_partitions: 3,
                    right_partitions: 2,
                },
                "{label}: error"
            );
            assert_eq!(error.to_string(), message, "{label}: message");
        } else {
            assert_eq!(
                result.unwrap().collect(),
                pairs(&row["vertices"]),
                "{label}"
            );
        }
    }
}
