use engine_graph::{Edge, Graph, TripletFields};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_shared_cache_4_3_0.json");

fn expected(label: &str) -> (bool, bool) {
    let fixture: Value = serde_json::from_str(REFERENCE).unwrap();
    let levels = fixture[label].as_array().unwrap();
    assert_eq!(levels.len(), 2);
    (levels[0].as_bool().unwrap(), levels[1].as_bool().unwrap())
}

fn assert_state<V, E>(label: &str, graph: &Graph<V, E>) {
    assert_eq!(
        (graph.is_vertices_cached(), graph.is_edges_cached()),
        expected(label),
        "Spark 4.3.0 shared cache state for {label}"
    );
}

fn edge_graph() -> Graph<i32, i32> {
    Graph::from_edges(vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8)], 0)
}

#[test]
fn graph_cache_flags_follow_shared_spark_rdd_state() {
    let same_source = edge_graph();
    let same_result = same_source.map_vertices(|_, value| value + 1);
    assert_state("map_vertices_same_source", &same_source);
    assert_state("map_vertices_same_result", &same_result);

    let changed_source = edge_graph();
    let changed_result = changed_source.map_vertices_to(|_, value| value.to_string());
    assert_state("map_vertices_changed_source", &changed_source);
    assert_state("map_vertices_changed_result", &changed_result);

    let triplet_source = edge_graph();
    let mut triplet_result = triplet_source.map_triplets(|triplet| triplet.edge_attr + 1);
    assert_state("map_triplets_source", &triplet_source);
    assert_state("map_triplets_result", &triplet_result);
    triplet_result.unpersist_vertices();
    assert_state(
        "map_triplets_after_result_unpersist_vertices",
        &triplet_source,
    );

    let fields_source = edge_graph();
    let fields_result =
        fields_source.map_triplets_with_fields(TripletFields::SRC, |triplet| triplet.edge_attr + 1);
    assert_state("map_triplets_fields_source", &fields_source);
    assert_state("map_triplets_fields_result", &fields_result);

    let edge_source = edge_graph();
    let mut edge_result = edge_source.map_edges(|edge| edge.attr + 1);
    assert_state("map_edges_source", &edge_source);
    assert_state("map_edges_result", &edge_result);
    edge_result.cache();
    assert_state("map_edges_after_result_cache_source", &edge_source);
    assert_state("map_edges_after_result_cache_result", &edge_result);
    edge_result.unpersist_vertices();
    assert_state(
        "map_edges_after_result_unpersist_vertices_source",
        &edge_source,
    );

    let clone_source = edge_graph();
    let mut clone = clone_source.clone();
    clone.cache();
    assert_state("clone_after_cache_source", &clone_source);
    clone.unpersist_vertices();
    assert_state("clone_after_unpersist_vertices_source", &clone_source);
    clone.unpersist();
    assert_state("clone_after_unpersist_source", &clone_source);
}
