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
fn subgraph_matches_spark_triplet_and_vertex_predicates() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/subgraph_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 3);
    let graph = Graph::try_new(
        [
            (-1, 20),
            (0, 20),
            (1, 30),
            (2, 40),
            (99, 99),
            (i64::MIN, 10),
            (i64::MAX, 50),
            (100, 1),
        ],
        vec![
            Edge::new(-1, 1, 3),
            Edge::new(0, 1, 5),
            Edge::new(1, 0, 7),
            Edge::new(1, 1, 9),
            Edge::new(1, 2, 11),
            Edge::new(2, 99, 13),
            Edge::new(i64::MIN, 1, 15),
            Edge::new(99, 1, 17),
            Edge::new(2, i64::MAX, 19),
            Edge::new(100, 2, 21),
            Edge::new(0, 0, 25),
            Edge::new(2, 2, 27),
        ],
    )
    .unwrap();

    let composed = graph.subgraph(
        |triplet: EdgeTriplet<'_, i32, i32>| {
            triplet.src_attr < triplet.dst_attr && triplet.edge_attr % 2 == 1
        },
        |id, attr| id != 99 && *attr < 90,
    );
    assert_graph_matches(&rows[0], &composed);

    let vertex_only = graph.subgraph(|_| true, |id, _| (-1..=1).contains(&id));
    assert_graph_matches(&rows[1], &vertex_only);

    let empty = graph.subgraph(|_| true, |_, _| false);
    assert_graph_matches(&rows[2], &empty);

    // The old edge-only API remains available with an explicit local name.
    let local_compatibility =
        graph.subgraph_by_edge(|id, _| (-1..=1).contains(&id), |edge| edge.attr % 2 == 1);
    assert_eq!(local_compatibility.vertex_count(), 3);
    assert_eq!(local_compatibility.edge_count(), 5);
}
