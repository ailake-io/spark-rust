use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/graph_vertex_merge_4_3_0.json")).unwrap()
}

fn vertices(row: &Value) -> BTreeMap<i64, i32> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

fn edges(row: &Value) -> Vec<(i64, i64, String)> {
    let mut values = row["edges"]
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
        .collect::<Vec<_>>();
    values.sort();
    values
}

#[test]
fn graph_vertex_merge_matches_spark_duplicates_defaults_and_edges() {
    let input_edges = vec![
        Edge::new(1, 2, "a".to_owned()),
        Edge::new(2, 3, "b".to_owned()),
        Edge::new(3, 3, "self".to_owned()),
        Edge::new(i64::MIN, 1, "extreme".to_owned()),
        Edge::new(1, 2, "parallel".to_owned()),
    ];
    let input_vertices = vec![(1, 10), (1, 3), (2, -5), (9, 99)];
    let empty_vertices = Vec::<(i64, i32)>::new();

    let graphs = [
        Graph::from_vertices_and_edges_with_merge(
            input_vertices.clone(),
            input_edges.clone(),
            7,
            i32::wrapping_add,
        ),
        Graph::from_vertices_and_edges_with_merge(
            empty_vertices.clone(),
            input_edges.clone(),
            -4,
            i32::wrapping_add,
        ),
        Graph::from_vertices_and_edges_with_merge(
            vec![(5, 4), (5, 6), (8, -2)],
            Vec::new(),
            100,
            i32::wrapping_add,
        ),
        Graph::from_vertices_and_edges_with_merge(
            empty_vertices,
            Vec::new(),
            11,
            i32::wrapping_add,
        ),
    ];

    for (graph, expected) in graphs.iter().zip(reference()) {
        assert_eq!(graph.vertices(), &vertices(&expected));
        let mut actual_edges = graph
            .edges()
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
            .collect::<Vec<_>>();
        actual_edges.sort();
        assert_eq!(actual_edges, edges(&expected));
    }
}
