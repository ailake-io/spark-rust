use engine_graph::{Edge, EdgeTriplet, Graph};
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
fn filter_uses_preprocessed_values_but_returns_original_attributes() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/graph_filter_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 2);
    let graph = Graph::try_new(
        [
            (-2, 10),
            (0, 20),
            (1, 30),
            (2, 40),
            (9, 90),
            (i64::MIN, 5),
            (i64::MAX, 50),
            (100, 1),
        ],
        vec![
            Edge::new(-2, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(1, 0, 3),
            Edge::new(1, 2, 4),
            Edge::new(2, 9, 5),
            Edge::new(2, 2, 6),
            Edge::new(i64::MIN, 1, 7),
            Edge::new(2, i64::MAX, 8),
            Edge::new(100, 2, 9),
        ],
    )
    .unwrap();

    let filtered = graph.filter(
        |source| {
            source
                .map_vertices_to(|_, attr| (attr * 2).to_string())
                .map_edges(|edge| (edge.attr + 10).to_string())
        },
        |triplet: EdgeTriplet<'_, String, String>| {
            triplet.src_attr.parse::<i32>().unwrap() < triplet.dst_attr.parse::<i32>().unwrap()
                && triplet.edge_attr.parse::<i32>().unwrap() >= 12
        },
        |id, attr| id != 9 && attr.parse::<i32>().unwrap() >= 40,
    );
    assert_graph_matches(&rows[0], &filtered);

    let empty = graph.filter(|source| source.clone(), |_| true, |_, _| false);
    assert_graph_matches(&rows[1], &empty);
}
