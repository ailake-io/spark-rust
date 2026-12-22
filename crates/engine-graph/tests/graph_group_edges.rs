use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_vertices(row: &Value) -> BTreeMap<i64, String> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            (
                vertex[0].as_i64().unwrap(),
                vertex[1].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn expected_edges(row: &Value) -> Vec<(i64, i64, i32)> {
    let mut edges: Vec<_> = row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            (
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect();
    edges.sort();
    edges
}

fn assert_graph_matches(row: &Value, graph: &Graph<String, i32>) {
    assert_eq!(graph.vertices(), &expected_vertices(row));
    let mut actual_edges: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    actual_edges.sort();
    assert_eq!(actual_edges, expected_edges(row));
}

#[test]
fn group_edges_matches_spark_outputs_across_partition_counts() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/group_edges_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 4);
    let graph = Graph::try_new(
        [
            (i64::MIN, "minimum".to_owned()),
            (-1, "negative".to_owned()),
            (0, "zero".to_owned()),
            (1, "one".to_owned()),
            (2, "two".to_owned()),
            (i64::MAX, "maximum".to_owned()),
            (99, "isolated".to_owned()),
        ],
        vec![
            Edge::new(-1, 0, 2),
            Edge::new(-1, 0, 3),
            Edge::new(0, -1, 4),
            Edge::new(0, -1, 5),
            Edge::new(0, 0, 7),
            Edge::new(0, 0, 8),
            Edge::new(1, 2, 10),
            Edge::new(2, 1, -4),
            Edge::new(2, 1, 1),
            Edge::new(i64::MIN, i64::MAX, 100),
            Edge::new(i64::MIN, i64::MAX, -40),
        ],
    )
    .unwrap();
    let expected_ids = [1, 2, 5];
    for (index, partitions) in expected_ids.into_iter().enumerate() {
        assert_eq!(rows[index]["name"], format!("partitions_{partitions}"));
        assert_graph_matches(&rows[index], &graph.group_edges(|left, right| left + right));
    }

    let empty = Graph::<String, i32>::try_new([], Vec::new()).unwrap();
    assert_graph_matches(&rows[3], &empty.group_edges(|left, right| left + right));
}
