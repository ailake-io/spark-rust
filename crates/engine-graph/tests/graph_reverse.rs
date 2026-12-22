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

#[test]
fn reverse_matches_spark_and_preserves_vertices_and_edge_attributes() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/graph_reverse_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 2);
    let graph = Graph::try_new(
        [
            (-2, "negative"),
            (0, "zero"),
            (1, "one"),
            (2, "two"),
            (9, "endpoint"),
            (777, "isolated"),
            (i64::MIN, "minimum"),
            (i64::MAX, "maximum"),
        ]
        .map(|(id, attr)| (id, attr.to_owned())),
        vec![
            Edge::new(-2, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(0, 1, 3),
            Edge::new(1, -2, 4),
            Edge::new(1, 1, 5),
            Edge::new(2, 9, 6),
            Edge::new(i64::MIN, i64::MAX, 7),
        ],
    )
    .unwrap();
    let reversed = graph.reverse();
    assert_eq!(reversed.vertices(), &expected_vertices(&rows[0]));
    let mut actual: Vec<_> = reversed
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    actual.sort();
    assert_eq!(actual, expected_edges(&rows[0]));

    let empty = Graph::<String, i32>::try_new([], Vec::new()).unwrap();
    let reversed_empty = empty.reverse();
    assert!(expected_vertices(&rows[1]).is_empty());
    assert!(expected_edges(&rows[1]).is_empty());
    assert!(reversed_empty.vertices().is_empty());
    assert!(reversed_empty.edges().is_empty());
}
