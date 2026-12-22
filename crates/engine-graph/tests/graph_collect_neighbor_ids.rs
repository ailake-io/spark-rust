use engine_graph::{Edge, EdgeDirection, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_neighbors(row: &Value) -> BTreeMap<i64, Vec<i64>> {
    row["neighbors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            (
                vertex[0].as_i64().unwrap(),
                vertex[1]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| id.as_i64().unwrap())
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn collect_neighbor_ids_matches_graphx_directions_duplicates_and_error() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/collect_neighbor_ids_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 4);
    let graph = Graph::try_new(
        [
            (-1, "negative"),
            (0, "zero"),
            (1, "one"),
            (2, "two"),
            (9, "isolated"),
            (i64::MIN, "minimum"),
        ],
        vec![
            Edge::new(-1, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(0, 1, 3),
            Edge::new(1, -1, 4),
            Edge::new(1, 1, 5),
            Edge::new(1, 2, 6),
            Edge::new(i64::MIN, 1, 7),
        ],
    )
    .unwrap();

    for (index, direction) in [EdgeDirection::In, EdgeDirection::Out, EdgeDirection::Either]
        .into_iter()
        .enumerate()
    {
        let mut actual = graph.collect_neighbor_ids(direction).unwrap();
        for ids in actual.values_mut() {
            ids.sort_unstable();
        }
        assert_eq!(actual, expected_neighbors(&rows[index]));
    }

    let expected_error = rows[3]["error"].as_str().unwrap();
    let actual_error = GraphError::UnsupportedNeighborIdDirection.to_string();
    assert!(expected_error.ends_with(&actual_error));
    assert_eq!(
        graph.collect_neighbor_ids(EdgeDirection::Both),
        Err(GraphError::UnsupportedNeighborIdDirection)
    );
}
