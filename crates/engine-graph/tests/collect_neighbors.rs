use engine_graph::{Edge, EdgeDirection, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_neighbors(row: &Value) -> BTreeMap<i64, Vec<(i64, i32)>> {
    row["neighbors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            let neighbors = vertex[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
                .collect();
            (vertex[0].as_i64().unwrap(), neighbors)
        })
        .collect()
}

#[test]
fn collect_neighbors_matches_graphx_directions_and_both_error() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/collect_neighbors_4_3_0.json")).unwrap();
    let graph = Graph::try_new(
        [(-2, -20), (0, 0), (2, 20), (9, 90), (i64::MAX, 99)],
        vec![
            Edge::new(-2, 0, "a"),
            Edge::new(-2, 0, "b"),
            Edge::new(0, 0, "self"),
            Edge::new(2, -2, "back"),
            Edge::new(i64::MAX, 0, "extreme"),
        ],
    )
    .unwrap();

    for (name, direction) in [
        ("in", EdgeDirection::In),
        ("out", EdgeDirection::Out),
        ("either", EdgeDirection::Either),
    ] {
        let expected_row = reference["directions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap();
        let actual = graph.collect_neighbors(direction).unwrap();
        let actual: BTreeMap<_, Vec<_>> = actual
            .into_iter()
            .map(|(id, mut neighbors)| {
                neighbors.sort_by_key(|(neighbor_id, _)| *neighbor_id);
                (
                    id,
                    neighbors
                        .into_iter()
                        .map(|(neighbor_id, attr)| (neighbor_id, *attr))
                        .collect(),
                )
            })
            .collect();
        assert_eq!(actual, expected_neighbors(expected_row), "direction={name}");
    }

    let error = graph.collect_neighbors(EdgeDirection::Both).unwrap_err();
    assert_eq!(error, GraphError::UnsupportedEdgeDirection);
    assert_eq!(error.to_string(), reference["bothError"]["message"]);
}
