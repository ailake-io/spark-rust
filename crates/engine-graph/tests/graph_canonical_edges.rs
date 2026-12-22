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

fn assert_graph_matches(row: &Value, graph: &Graph<i32, i32>) {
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
fn canonical_edges_match_spark_direction_and_merge_semantics() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/canonical_edges_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 3);
    let vertices = [
        (-3, -30),
        (0, 0),
        (1, 10),
        (2, 20),
        (9, 90),
        (i64::MIN, -100),
        (i64::MAX, 100),
    ];
    let graph = Graph::try_new(
        vertices,
        vec![
            Edge::new(0, 1, 1),
            Edge::new(0, 1, 2),
            Edge::new(1, 0, 4),
            Edge::new(1, 0, 5),
            Edge::new(-3, 2, 10),
            Edge::new(2, -3, 20),
            Edge::new(1, 1, 7),
            Edge::new(1, 1, 8),
            Edge::new(2, 9, 30),
            Edge::new(i64::MAX, i64::MIN, 200),
            Edge::new(i64::MIN, i64::MAX, 100),
            Edge::new(0, 0, 3),
        ],
    )
    .unwrap();
    assert_graph_matches(
        &rows[0],
        &graph.convert_to_canonical_edges_by(|left, right| left + right),
    );

    let no_collisions = Graph::try_new(
        vertices,
        vec![
            Edge::new(1, 0, 4),
            Edge::new(1, 1, 7),
            Edge::new(i64::MAX, i64::MIN, 200),
            Edge::new(2, 9, 30),
        ],
    )
    .unwrap();
    assert_graph_matches(&rows[1], &no_collisions.convert_to_canonical_edges());

    let empty = Graph::<i32, i32>::try_new([], Vec::new()).unwrap();
    assert_graph_matches(&rows[2], &empty.convert_to_canonical_edges());
}
