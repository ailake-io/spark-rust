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

fn edge_rows(row: &Value) -> Vec<(i64, i64, String)> {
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

fn assert_graph_matches(graph: &Graph<String, String>, expected: &Value) {
    assert_eq!(graph.vertices(), &expected_vertices(expected));
    let mut actual: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
        .collect();
    actual.sort();
    assert_eq!(actual, edge_rows(expected));
}

#[test]
fn graph_builders_match_spark_default_vertex_and_duplicate_edge_semantics() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/graph_builders_4_3_0.json")).unwrap();
    let edges = vec![
        Edge::new(1, 2, "a".to_owned()),
        Edge::new(2, 1, "back".to_owned()),
        Edge::new(1, 2, "parallel".to_owned()),
        Edge::new(4, 4, "self".to_owned()),
        Edge::new(i64::MIN, 2, "extreme".to_owned()),
    ];

    let from_edges = Graph::from_edges(edges.clone(), "default".to_owned());
    assert_graph_matches(&from_edges, &reference["from_edges"]);

    let explicit_vertices = vec![
        (1, "one".to_owned()),
        (3, "three".to_owned()),
        (9, "isolated".to_owned()),
    ];
    let graph_apply =
        Graph::from_vertices_and_edges(explicit_vertices, edges, "default".to_owned());
    assert_graph_matches(&graph_apply, &reference["graph_apply"]);

    let empty_apply = Graph::from_vertices_and_edges(
        Vec::<(i64, String)>::new(),
        Vec::new(),
        "default".to_owned(),
    );
    assert_graph_matches(&empty_apply, &reference["empty_apply"]);
    let empty_from_edges = Graph::<String, String>::from_edges(Vec::new(), "default".to_owned());
    assert_graph_matches(&empty_from_edges, &reference["empty_from_edges"]);
}
