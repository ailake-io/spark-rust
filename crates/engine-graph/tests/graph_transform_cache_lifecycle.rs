use engine_graph::{Edge, Graph, TripletFields};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_transform_cache_4_3_0.json");

fn expected(label: &str) -> (bool, bool) {
    let fixture: Value = serde_json::from_str(REFERENCE).unwrap();
    let levels = fixture[label].as_array().unwrap();
    assert_eq!(levels.len(), 2);
    (levels[0].as_bool().unwrap(), levels[1].as_bool().unwrap())
}

fn assert_cache_state<V, E>(label: &str, graph: &Graph<V, E>) {
    assert_eq!(
        (graph.is_vertices_cached(), graph.is_edges_cached()),
        expected(label),
        "Spark 4.3.0 cache state for {label}"
    );
}

fn standard_graph() -> Graph<i32, i32> {
    Graph::from_vertices_and_edges(
        [(1, 10), (2, 20), (3, 30), (9, 90)],
        vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8)],
        0,
    )
}

fn edge_graph() -> Graph<i32, i32> {
    Graph::from_edges(vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8)], 0)
}

#[test]
fn graph_transform_cache_metadata_matches_spark_4_3_0() {
    let base = standard_graph();
    assert_cache_state("base", &base);
    assert_cache_state(
        "map_vertices_same",
        &base.map_vertices(|_, value| value + 1),
    );
    assert_cache_state(
        "map_vertices_changed",
        &base.map_vertices_to(|_, value| value.to_string()),
    );
    assert_cache_state("map_edges_same", &base.map_edges(|edge| edge.attr + 1));
    assert_cache_state(
        "map_edges_changed",
        &base.map_edges(|edge| edge.attr.to_string()),
    );
    assert_cache_state(
        "map_triplets_same",
        &base.map_triplets(|triplet| triplet.edge_attr + 1),
    );
    assert_cache_state(
        "map_triplets_changed",
        &base.map_triplets(|triplet| triplet.edge_attr.to_string()),
    );
    assert_cache_state(
        "map_triplets_fields",
        &base.map_triplets_with_fields(TripletFields::SRC, |triplet| triplet.edge_attr + 1),
    );

    let from_edges = edge_graph();
    assert_cache_state("from_edges", &from_edges);
    assert_cache_state(
        "from_edges_map_vertices_same",
        &edge_graph().map_vertices(|_, value| value + 1),
    );
    assert_cache_state(
        "from_edges_map_vertices_changed",
        &edge_graph().map_vertices_to(|_, value| value.to_string()),
    );
    assert_cache_state(
        "from_edges_map_edges",
        &edge_graph().map_edges(|edge| edge.attr + 1),
    );
    assert_cache_state(
        "from_edges_map_triplets",
        &edge_graph().map_triplets(|triplet| triplet.edge_attr + 1),
    );
}
