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
fn join_vertices_matches_spark_inner_join_semantics() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/join_vertices_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 3);
    let graph = Graph::try_new(
        [(-3, -30), (0, 0), (1, 10), (i64::MAX, 99)],
        vec![
            Edge::new(-3, 0, "a".to_owned()),
            Edge::new(0, 1, "b".to_owned()),
            Edge::new(1, 1, "self".to_owned()),
            Edge::new(1, 0, "back".to_owned()),
            Edge::new(1, 0, "parallel".to_owned()),
        ],
    )
    .unwrap();
    let updates = BTreeMap::from([(0, 5), (1, -2), (88, 1000), (i64::MIN, 7)]);
    assert_graph_matches(
        &rows[0],
        &graph.join_vertices(&updates, |_, old, update| old + update),
    );

    let empty_updates = BTreeMap::new();
    assert_graph_matches(
        &rows[1],
        &graph.join_vertices(&empty_updates, |_, old, update: &i32| old + update),
    );

    let empty_graph = Graph::<i32, String>::try_new([], Vec::new()).unwrap();
    let orphan_update = BTreeMap::from([(8, 123)]);
    assert_graph_matches(
        &rows[2],
        &empty_graph.join_vertices(&orphan_update, |_, old, update| old + update),
    );
}
