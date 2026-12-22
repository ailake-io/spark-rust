use engine_graph::{Edge, Graph};
use serde_json::Value;

fn assert_cache_state(row: &Value, graph: &Graph<i32, i32>) {
    let label = row["case"].as_str().unwrap();
    let expected_vertices = row["verticesCached"].as_bool().unwrap();
    let expected_edges = row["edgesCached"].as_bool().unwrap();
    assert_eq!(graph.is_vertices_cached(), expected_vertices, "{label}");
    assert_eq!(graph.is_edges_cached(), expected_edges, "{label}");
    assert_eq!(
        graph.is_cached(),
        expected_vertices && expected_edges,
        "{label}"
    );
}

fn vertices() -> [(i64, i32); 3] {
    [(1, 1), (2, 2), (3, 3)]
}

fn edges() -> Vec<Edge<i32>> {
    vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8)]
}

#[test]
fn graph_cache_state_matches_spark_storage_level_lifecycle() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/graph_cache_lifecycle_4_3_0.json")).unwrap();

    let mut graph = Graph::from_vertices_and_edges(vertices(), edges(), 0);
    assert_cache_state(&rows[0], &graph);

    let from_edges = Graph::from_edges(edges(), 0);
    assert_cache_state(&rows[1], &from_edges);

    let from_edge_tuples = Graph::<i32, i32>::from_edge_tuples([(1, 2), (2, 3)], 0, None);
    assert_cache_state(&rows[2], &from_edge_tuples);

    graph.cache();
    assert_cache_state(&rows[3], &graph);
    graph.unpersist_vertices();
    assert_cache_state(&rows[4], &graph);
    graph.unpersist();
    assert_cache_state(&rows[5], &graph);
    graph.persist();
    assert_cache_state(&rows[6], &graph);

    let strict_local_constructor = Graph::try_new(vertices(), edges()).unwrap();
    assert!(!strict_local_constructor.is_vertices_cached());
    assert!(!strict_local_constructor.is_edges_cached());
}
