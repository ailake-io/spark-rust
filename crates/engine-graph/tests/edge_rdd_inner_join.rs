use engine_graph::{Edge, EdgeRDD, Graph, GraphError};
use serde_json::Value;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/edge_rdd_inner_join_4_3_0.json")).unwrap()
}

fn edges(row: &Value, field: &str) -> Vec<Edge<String>> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            Edge::new(
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn rows(mut edges: Vec<Edge<String>>) -> Vec<(i64, i64, String)> {
    let mut values = edges
        .drain(..)
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect::<Vec<_>>();
    values.sort();
    values
}

fn expected(row: &Value) -> Vec<(i64, i64, String)> {
    row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            (
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[test]
fn edge_rdd_inner_join_matches_spark_duplicates_and_partitioning() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let left = EdgeRDD::from_graph(&Graph::from_edges(edges(&row, "left"), ()), 3).unwrap();
        let right_partitions = if label == "partition_count_mismatch" {
            2
        } else {
            3
        };
        let right = EdgeRDD::from_graph(
            &Graph::from_edges(edges(&row, "right"), ()),
            right_partitions,
        )
        .unwrap();
        let result = left.inner_join(&right, |_, _, left, right| format!("{left}|{right}"));

        if let Some(message) = row["message"].as_str() {
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("{label}: expected partition mismatch"),
            };
            assert_eq!(
                error,
                GraphError::EdgeRddPartitionCountMismatch {
                    left_partitions: 3,
                    right_partitions: 2,
                },
                "{label}: error"
            );
            assert_eq!(error.to_string(), message, "{label}: message");
        } else {
            let result = result.unwrap();
            assert_eq!(rows(result.collect()), expected(&row), "{label}: edges");
            assert_eq!(
                result.num_partitions(),
                row["partitions"].as_u64().unwrap() as usize,
                "{label}: partitions"
            );
        }
    }
}
