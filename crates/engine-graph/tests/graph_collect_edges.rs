use engine_graph::{Edge, EdgeDirection, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

type EdgeRow = (i64, i64, String);

fn expected_incident_edges(row: &Value) -> BTreeMap<i64, Vec<EdgeRow>> {
    row["incidentEdges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            let mut edges: Vec<_> = vertex[1]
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
            (vertex[0].as_i64().unwrap(), edges)
        })
        .collect()
}

#[test]
fn collect_edges_matches_graphx_and_omits_isolated_vertices() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/collect_edges_4_3_0.json")).unwrap();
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
            Edge::new(-1, 0, "a".to_owned()),
            Edge::new(0, 1, "b1".to_owned()),
            Edge::new(0, 1, "b2".to_owned()),
            Edge::new(1, -1, "back".to_owned()),
            Edge::new(1, 1, "self".to_owned()),
            Edge::new(i64::MIN, 1, "extreme".to_owned()),
        ],
    )
    .unwrap();
    for (index, direction) in [EdgeDirection::In, EdgeDirection::Out, EdgeDirection::Either]
        .into_iter()
        .enumerate()
    {
        let actual: BTreeMap<_, Vec<_>> = graph
            .collect_edges(direction)
            .unwrap()
            .into_iter()
            .map(|(id, edges)| {
                let mut rows: Vec<_> = edges
                    .into_iter()
                    .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
                    .collect();
                rows.sort();
                (id, rows)
            })
            .collect();
        assert_eq!(actual, expected_incident_edges(&rows[index]));
    }

    let expected_error = rows[3]["error"].as_str().unwrap();
    assert!(expected_error.ends_with(&GraphError::UnsupportedEdgeDirection.to_string()));
    assert_eq!(
        graph.collect_edges(EdgeDirection::Both),
        Err(GraphError::UnsupportedEdgeDirection)
    );
}
