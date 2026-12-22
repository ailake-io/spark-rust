use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_vertices(row: &Value) -> BTreeMap<i64, i32> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            (
                vertex[0].as_i64().unwrap(),
                vertex[1].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect()
}

fn expected_edges(row: &Value) -> Vec<(i64, i64, String)> {
    let mut edges: Vec<_> = row["edges"]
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
        .collect();
    edges.sort();
    edges
}

fn assert_graph_matches(row: &Value, graph: &Graph<i32, String>) {
    assert_eq!(graph.vertices(), &expected_vertices(row));
    let mut actual_edges: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
        .collect();
    actual_edges.sort();
    assert_eq!(actual_edges, expected_edges(row));
}

#[test]
fn remove_self_edges_matches_spark_and_preserves_other_graph_data() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/remove_self_edges_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 2);
    let graph = Graph::try_new(
        [
            (-1, 10),
            (0, 20),
            (1, 30),
            (9, 90),
            (i64::MIN, 5),
            (i64::MAX, 99),
        ],
        vec![
            Edge::new(-1, -1, "negative-self".to_owned()),
            Edge::new(0, 1, "forward".to_owned()),
            Edge::new(1, 0, "reverse".to_owned()),
            Edge::new(1, 1, "self".to_owned()),
            Edge::new(0, 1, "parallel".to_owned()),
            Edge::new(i64::MIN, i64::MIN, "extreme-self".to_owned()),
            Edge::new(i64::MIN, i64::MAX, "extreme-link".to_owned()),
        ],
    )
    .unwrap();
    assert_graph_matches(&rows[0], &graph.remove_self_edges());

    let empty = Graph::<i32, String>::try_new([], Vec::new()).unwrap();
    assert_graph_matches(&rows[1], &empty.remove_self_edges());
}
