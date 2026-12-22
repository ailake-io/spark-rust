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

#[test]
fn outer_join_vertices_matches_spark_left_join_semantics() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/outer_join_vertices_4_3_0.json")).unwrap();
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
    let updates = BTreeMap::from([
        (0, "zero".to_owned()),
        (1, "one".to_owned()),
        (88, "extra".to_owned()),
        (i64::MIN, "minimum".to_owned()),
    ]);
    let joined = graph.outer_join_vertices_to(&updates, |id, old, update| {
        format!(
            "{old}|{}|{id}",
            update.map(String::as_str).unwrap_or("NONE")
        )
    });
    assert_eq!(joined.vertices(), &expected_vertices(&rows[0]));
    let mut joined_edges: Vec<_> = joined
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
        .collect();
    joined_edges.sort();
    assert_eq!(joined_edges, expected_edges(&rows[0]));

    let empty_updates =
        graph.outer_join_vertices_to(&BTreeMap::<i64, String>::new(), |id, old, update| {
            format!(
                "{old}|{}|{id}",
                update.map(String::as_str).unwrap_or("NONE")
            )
        });
    assert_eq!(empty_updates.vertices(), &expected_vertices(&rows[1]));
    let mut empty_update_edges: Vec<_> = empty_updates
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
        .collect();
    empty_update_edges.sort();
    assert_eq!(empty_update_edges, expected_edges(&rows[1]));

    let empty_graph = Graph::<i32, String>::try_new([], Vec::new()).unwrap();
    let only_extra_update = BTreeMap::from([(8, "orphan".to_owned())]);
    let joined_empty = empty_graph.outer_join_vertices_to(&only_extra_update, |id, old, update| {
        format!(
            "{old}|{}|{id}",
            update.map(String::as_str).unwrap_or("NONE")
        )
    });
    assert!(joined_empty.vertices().is_empty());
    assert!(joined_empty.edges().is_empty());
    assert_eq!(joined_empty.vertices(), &expected_vertices(&rows[2]));
    assert_eq!(joined_empty.edges().len(), expected_edges(&rows[2]).len());
}
