use engine_graph::{Edge, Graph};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_transform_cache_followup_4_3_0.json");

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
        "Spark 4.3.0 transform cache state for {label}"
    );
}

fn fresh() -> Graph<i32, i32> {
    Graph::from_edges(
        vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8), Edge::new(3, 3, 9)],
        0,
    )
}

#[test]
fn reverse_mask_filter_and_subgraph_match_spark_cache_paths() {
    let reverse_source = fresh();
    let mut reverse_result = reverse_source.reverse();
    assert_state("reverse_source", &reverse_source);
    assert_state("reverse_result", &reverse_result);
    reverse_result.cache();
    assert_state("reverse_after_result_cache_source", &reverse_source);
    assert_state("reverse_after_result_cache_result", &reverse_result);
    reverse_result.unpersist_vertices();
    assert_state(
        "reverse_after_result_unpersist_vertices_source",
        &reverse_source,
    );

    let mask_source = fresh();
    let mask_other = fresh().subgraph(|triplet| triplet.dst_id != 3, |_, _| true);
    let mut mask_result = mask_source.mask(&mask_other);
    assert_state("mask_source", &mask_source);
    assert_state("mask_other", &mask_other);
    assert_state("mask_result", &mask_result);
    mask_result.cache();
    assert_state("mask_after_result_cache_source", &mask_source);
    assert_state("mask_after_result_cache_other", &mask_other);
    assert_state("mask_after_result_cache_result", &mask_result);
    mask_result.unpersist_vertices();
    assert_state("mask_after_result_unpersist_vertices_source", &mask_source);
    assert_state("mask_after_result_unpersist_vertices_other", &mask_other);

    let filter_source = fresh();
    let filter_result = filter_source.filter(
        |graph| graph.clone(),
        |triplet| *triplet.edge_attr > 0,
        |_, value| *value >= 0,
    );
    assert_state("filter_source", &filter_source);
    assert_state("filter_result", &filter_result);

    let filter_uncached_edges_source = fresh().map_edges(|edge| edge.attr + 1);
    assert_state(
        "filter_uncached_edges_before",
        &filter_uncached_edges_source,
    );
    let filter_uncached_edges_result = filter_uncached_edges_source.filter(
        |graph| graph.clone(),
        |triplet| *triplet.edge_attr > 0,
        |_, value| *value >= 0,
    );
    assert_state(
        "filter_uncached_edges_after_source",
        &filter_uncached_edges_source,
    );
    assert_state(
        "filter_uncached_edges_result",
        &filter_uncached_edges_result,
    );

    let subgraph_uncached_edges_source = fresh().map_edges(|edge| edge.attr + 1);
    let subgraph_uncached_edges_result =
        subgraph_uncached_edges_source.subgraph(|triplet| *triplet.edge_attr > 0, |_, _| true);
    assert_state(
        "subgraph_uncached_edges_source",
        &subgraph_uncached_edges_source,
    );
    assert_state(
        "subgraph_uncached_edges_result",
        &subgraph_uncached_edges_result,
    );
}
