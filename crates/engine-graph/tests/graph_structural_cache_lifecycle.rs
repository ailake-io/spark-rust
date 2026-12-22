use engine_graph::{Edge, Graph};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_structural_cache_4_3_0.json");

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
        "Spark 4.3.0 structural cache state for {label}"
    );
}

fn fresh() -> Graph<i32, i32> {
    Graph::from_edges(
        vec![
            Edge::new(1, 2, 7),
            Edge::new(1, 2, 3),
            Edge::new(2, 1, 8),
            Edge::new(2, 2, 9),
        ],
        0,
    )
}

#[test]
fn structural_graph_operations_match_spark_cache_paths() {
    let group_source = fresh();
    let group_result = group_source.group_edges(|left, right| left + right);
    assert_state("group_source", &group_source);
    assert_state("group_result", &group_result);

    let group_alias_source = fresh();
    let mut group_alias_result = group_alias_source.group_edges(|left, right| left + right);
    group_alias_result.cache();
    assert_state("group_after_result_cache_source", &group_alias_source);
    assert_state("group_after_result_cache_result", &group_alias_result);
    group_alias_result.unpersist_vertices();
    assert_state(
        "group_after_result_unpersist_vertices_source",
        &group_alias_source,
    );

    let subgraph_source = fresh();
    let subgraph_result = subgraph_source.subgraph(|triplet| *triplet.edge_attr >= 0, |_, _| true);
    assert_state("subgraph_source", &subgraph_source);
    assert_state("subgraph_result", &subgraph_result);

    let remove_source = fresh();
    let remove_result = remove_source.remove_self_edges();
    assert_state("remove_self_source", &remove_source);
    assert_state("remove_self_result", &remove_result);

    let canonical_source = fresh();
    let canonical_result =
        canonical_source.convert_to_canonical_edges_by(|left, right| left + right);
    assert_state("canonical_source", &canonical_source);
    assert_state("canonical_result", &canonical_result);
}
