use engine_graph::generators::rmat_graph;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn validate_rmat_shape(
    vertices: &BTreeMap<i64, i32>,
    edges: &[(i64, i64, i32)],
    padded: i64,
    expected_edge_count: usize,
    label: &str,
) {
    assert_eq!(edges.len(), expected_edge_count, "{label}: edge count");
    let mut unique_edges = BTreeSet::new();
    let mut incident = BTreeSet::new();
    let mut out_degrees = BTreeMap::<i64, i32>::new();
    for &(src, dst, attr) in edges {
        assert_eq!(attr, 1, "{label}: edge attribute");
        assert!((padded / 2..padded).contains(&src), "{label}: source {src}");
        assert!(
            (padded / 2..padded).contains(&dst),
            "{label}: destination {dst}"
        );
        assert!(unique_edges.insert((src, dst)), "{label}: duplicate edge");
        incident.insert(src);
        incident.insert(dst);
        *out_degrees.entry(src).or_default() += 1;
    }
    let expected_vertices: BTreeMap<_, _> = incident
        .into_iter()
        .map(|id| (id, out_degrees.get(&id).copied().unwrap_or(0)))
        .collect();
    assert_eq!(
        *vertices, expected_vertices,
        "{label}: endpoint vertices/out-degree attrs"
    );
}

#[test]
fn rmat_graph_matches_spark_shape_and_vertex_semantics() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/graph_generators_rmat_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 8);

    for row in rows {
        let requested = row["requested"].as_u64().unwrap() as usize;
        let count = row["numEdges"].as_u64().unwrap() as usize;
        let padded = row["padded"].as_i64().unwrap();
        let label = format!("requested={requested}, edges={count}");

        let spark_edges: Vec<_> = row["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge| {
                (
                    edge[0].as_i64().unwrap(),
                    edge[1].as_i64().unwrap(),
                    edge[2].as_i64().unwrap() as i32,
                )
            })
            .collect();
        let spark_vertices: BTreeMap<_, _> = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|vertex| {
                (
                    vertex[0].as_i64().unwrap(),
                    vertex[1].as_i64().unwrap() as i32,
                )
            })
            .collect();
        validate_rmat_shape(
            &spark_vertices,
            &spark_edges,
            padded,
            count,
            &format!("Spark {label}"),
        );

        let graph = rmat_graph(requested, count, 0x5eed).unwrap();
        let rust_edges: Vec<_> = graph
            .edges()
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
            .collect();
        validate_rmat_shape(
            graph.vertices(),
            &rust_edges,
            padded,
            count,
            &format!("Rust {label}"),
        );
    }
}
