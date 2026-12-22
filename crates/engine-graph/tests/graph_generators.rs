use engine_graph::generators::{grid_graph, star_graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn rows() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/graph_generators_4_3_0.json")).unwrap()
}

fn expected_vertices(row: &Value) -> Vec<(i64, String)> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| {
            (
                pair[0].as_i64().unwrap(),
                pair[1].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}
fn expected_edges(row: &Value) -> Vec<(i64, i64, String)> {
    row["edges"]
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
        .collect()
}

#[test]
fn deterministic_graph_generators_match_spark_topology_and_attributes() {
    let rows = rows();
    assert_eq!(rows.len(), 16);
    for row in rows {
        let name = row["name"].as_str().unwrap();
        match name.strip_prefix("grid_") {
            Some(dimensions) => {
                let (r, c) = dimensions.split_once('_').unwrap();
                let graph =
                    grid_graph(r.parse::<i32>().unwrap(), c.parse::<i32>().unwrap()).unwrap();
                let vertices: BTreeMap<_, _> = graph
                    .vertices()
                    .iter()
                    .map(|(&id, &(row, column))| (id, format!("({row},{column})")))
                    .collect();
                assert_eq!(
                    vertices,
                    expected_vertices(&row).into_iter().collect(),
                    "{name}"
                );
                let mut actual: Vec<_> = graph
                    .edges()
                    .iter()
                    .map(|e| (e.src_id, e.dst_id, e.attr))
                    .collect();
                actual.sort_by_key(|edge| (edge.0, edge.1));
                let mut expected = expected_edges(&row);
                expected.sort_by_key(|edge| (edge.0, edge.1));
                assert_eq!(actual.len(), expected.len(), "{name}");
                for (edge, reference) in actual.iter().zip(expected) {
                    assert_eq!((edge.0, edge.1), (reference.0, reference.1), "{name}");
                    assert_eq!(
                        edge.2.to_bits(),
                        reference.2.parse::<f64>().unwrap().to_bits(),
                        "{name}"
                    );
                }
            }
            None => {
                let count = name.strip_prefix("star_").unwrap().parse::<i32>().unwrap();
                let graph = star_graph(count).unwrap();
                let vertices: BTreeMap<_, _> = graph
                    .vertices()
                    .iter()
                    .map(|(&id, &attr)| (id, attr.to_string()))
                    .collect();
                assert_eq!(
                    vertices,
                    expected_vertices(&row).into_iter().collect(),
                    "{name}"
                );
                let mut actual: Vec<_> = graph
                    .edges()
                    .iter()
                    .map(|e| (e.src_id, e.dst_id, e.attr))
                    .collect();
                actual.sort_by_key(|edge| (edge.0, edge.1));
                let mut expected = expected_edges(&row);
                expected.sort_by_key(|edge| (edge.0, edge.1));
                assert_eq!(actual.len(), expected.len(), "{name}");
                for (edge, reference) in actual.iter().zip(expected) {
                    assert_eq!((edge.0, edge.1), (reference.0, reference.1), "{name}");
                    assert_eq!(edge.2.to_string(), reference.2, "{name}");
                }
            }
        }
    }
}
