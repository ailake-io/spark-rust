use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

const REFERENCE: &str = include_str!("fixtures/graph_join_cache_4_3_0.json");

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
        "Spark 4.3.0 join cache state for {label}"
    );
}

fn edge_graph() -> Graph<i32, i32> {
    Graph::from_edges(vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8)], 0)
}

#[test]
fn graph_vertex_joins_match_spark_cache_paths() {
    let updates = BTreeMap::from([(1, 10), (99, 90)]);

    let same_source = edge_graph();
    let same_result = same_source.outer_join_vertices(&updates, |_, value, update| {
        update.map_or(*value, |updated| *updated)
    });
    assert_state("outer_same_source", &same_source);
    assert_state("outer_same_result", &same_result);

    let changed_source = edge_graph();
    let changed_result = changed_source.outer_join_vertices_to(&updates, |_, value, update| {
        update.map_or_else(|| value.to_string(), |updated| updated.to_string())
    });
    assert_state("outer_changed_source", &changed_source);
    assert_state("outer_changed_result", &changed_result);

    let join_source = edge_graph();
    let join_result = join_source.join_vertices(&updates, |_, value, update| value + update);
    assert_state("join_source", &join_source);
    assert_state("join_result", &join_result);
}
