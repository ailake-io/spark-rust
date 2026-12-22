use engine_graph::GraphError;
use engine_graph::generators::{MAX_GENERATED_EDGES, generate_random_edges};
use serde_json::Value;

#[test]
fn generate_random_edges_matches_spark_4_3_0_seeded_outputs() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/random_edges_generator_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 3);

    for row in rows {
        let label = row["case"].as_str().unwrap();
        let src = row["src"].as_i64().unwrap() as i32;
        let num_edges = row["numEdges"].as_i64().unwrap() as i32;
        let max_vertex_id = row["maxVertexId"].as_i64().unwrap() as i32;
        let seed = row["seed"].as_i64().unwrap();
        let actual = generate_random_edges(src, num_edges, max_vertex_id, seed).unwrap();
        let actual: Vec<_> = actual
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
            .collect();
        let expected: Vec<_> = row["edges"]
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
        assert_eq!(actual, expected, "{label}");
    }
}

#[test]
fn generate_random_edges_matches_spark_empty_and_invalid_bound_cases() {
    for (count, max_vertex_id) in [(0, 0), (-1, 5), (-1, -1)] {
        assert!(
            generate_random_edges(4, count, max_vertex_id, 42)
                .unwrap()
                .is_empty()
        );
    }
    for max_vertex_id in [0, -1] {
        assert_eq!(
            generate_random_edges(4, 1, max_vertex_id, 42).unwrap_err(),
            GraphError::InvalidRandomEdgeVertexBound
        );
    }
    assert_eq!(
        GraphError::InvalidRandomEdgeVertexBound.to_string(),
        "bound must be positive"
    );
}

#[test]
fn generate_random_edges_default_seed_stays_in_requested_range() {
    let edges = generate_random_edges(i32::MIN, 512, 17, -1).unwrap();
    assert_eq!(edges.len(), 512);
    assert!(edges.iter().all(|edge| edge.src_id == i64::from(i32::MIN)
        && (0..17).contains(&(edge.dst_id as i32))
        && edge.attr == 1));
}

#[test]
fn generate_random_edges_enforces_the_local_edge_budget() {
    let count = i32::try_from(MAX_GENERATED_EDGES + 1).unwrap();
    assert_eq!(
        generate_random_edges(1, count, 10, 42).unwrap_err(),
        GraphError::InvalidGeneratorSize
    );
}
