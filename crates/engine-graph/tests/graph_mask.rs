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

fn assert_graph_matches(row: &Value, graph: &Graph<String, String>) {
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
fn mask_matches_spark_vertex_and_directed_edge_intersection() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/graph_mask_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 2);

    let base = Graph::try_new(
        [
            (-1, "10".to_owned()),
            (0, "20".to_owned()),
            (1, "30".to_owned()),
            (2, "40".to_owned()),
        ],
        vec![
            Edge::new(-1, 0, "a".to_owned()),
            Edge::new(0, 1, "b1".to_owned()),
            Edge::new(0, 1, "b2".to_owned()),
            Edge::new(1, -1, "back".to_owned()),
            Edge::new(1, 1, "self".to_owned()),
            Edge::new(1, 2, "drop".to_owned()),
            Edge::new(2, 0, "reverse-only".to_owned()),
        ],
    )
    .unwrap();
    let other = Graph::try_new(
        [
            (-1, "x".to_owned()),
            (0, "y".to_owned()),
            (1, "z".to_owned()),
            (2, "w".to_owned()),
            (9, "extra".to_owned()),
        ],
        vec![
            Edge::new(-1, 0, 777),
            Edge::new(0, 1, 888),
            Edge::new(1, -1, 999),
            Edge::new(1, 1, 111),
            Edge::new(9, 9, 222),
            Edge::new(0, -1, 333),
            Edge::new(0, 2, 444),
        ],
    )
    .unwrap();
    assert_graph_matches(&rows[0], &base.mask(&other));

    let empty_edge_mask =
        Graph::<String, i32>::try_new([(0, "only".to_owned())], Vec::new()).unwrap();
    assert_graph_matches(&rows[1], &base.mask(&empty_edge_mask));
}
