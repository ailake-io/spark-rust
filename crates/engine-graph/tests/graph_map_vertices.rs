use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_i32_vertices(row: &Value) -> BTreeMap<i64, i32> {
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

fn expected_string_vertices(row: &Value) -> BTreeMap<i64, String> {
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

fn actual_edges<V>(graph: &Graph<V, i32>) -> Vec<(i64, i64, i32)> {
    let mut edges: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    edges.sort();
    edges
}

#[test]
fn map_vertices_matches_spark_for_same_and_changed_types() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/map_vertices_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 3);
    let graph = Graph::try_new(
        [
            (-2, 10),
            (0, 20),
            (1, 30),
            (2, 40),
            (9, 90),
            (777, 777),
            (i64::MIN, 5),
            (i64::MAX, 50),
        ],
        vec![
            Edge::new(-2, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(1, 0, 3),
            Edge::new(1, 1, 4),
            Edge::new(0, 1, 5),
            Edge::new(2, 9, 6),
            Edge::new(i64::MIN, i64::MAX, 7),
        ],
    )
    .unwrap();

    let changed_type = graph.map_vertices_to(|id, attr| format!("{id}:{}", attr + 1));
    assert_eq!(changed_type.vertices(), &expected_string_vertices(&rows[0]));
    assert_eq!(actual_edges(&changed_type), expected_edges(&rows[0]));

    let same_type = graph.map_vertices(|id, attr| attr + (id % 17) as i32);
    assert_eq!(same_type.vertices(), &expected_i32_vertices(&rows[1]));
    assert_eq!(actual_edges(&same_type), expected_edges(&rows[1]));

    let empty = Graph::<i32, i32>::try_new([], Vec::new()).unwrap();
    let mapped_empty = empty.map_vertices_to(|id, attr| format!("{id}:{attr}"));
    assert!(expected_string_vertices(&rows[2]).is_empty());
    assert!(expected_edges(&rows[2]).is_empty());
    assert!(mapped_empty.vertices().is_empty());
    assert!(mapped_empty.edges().is_empty());
}
