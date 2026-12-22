use engine_graph::{Edge, EdgeDirection, Graph, TripletFields};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_aggregate_cache_4_3_0.json");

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
        "Spark 4.3.0 aggregate cache state for {label}"
    );
}

fn fresh() -> Graph<i32, i32> {
    Graph::from_edges(
        vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8), Edge::new(3, 3, 9)],
        0,
    )
}

#[test]
fn graph_aggregate_and_neighbor_ops_match_spark_cache_side_effects() {
    let aggregate_source = fresh();
    let aggregate = aggregate_source.aggregate_messages(
        |_, _, _, _, _| (Some(1_i32), Some(1_i32)),
        |left, right| left + right,
    );
    assert_eq!(aggregate.count(), 3);
    assert_state("aggregate_source", &aggregate_source);

    let aggregate_uncached_edges_source = fresh().map_edges(|edge| edge.attr + 1);
    let aggregate = aggregate_uncached_edges_source.aggregate_messages(
        |_, _, _, _, _| (Some(1_i32), Some(1_i32)),
        |left, right| left + right,
    );
    assert_eq!(aggregate.count(), 3);
    assert_state(
        "aggregate_uncached_edges_source",
        &aggregate_uncached_edges_source,
    );

    let aggregate_fields_source = fresh();
    let aggregate = aggregate_fields_source.aggregate_messages_with_fields(
        TripletFields::SRC,
        |triplet| (triplet.src_attr.copied(), None),
        |left, right| left + right,
    );
    assert!(aggregate.count() > 0);
    assert_state("aggregate_fields_source", &aggregate_fields_source);

    let in_degrees_source = fresh();
    assert!(!in_degrees_source.in_degrees().is_empty());
    assert_state("in_degrees_source", &in_degrees_source);
    let out_degrees_source = fresh();
    assert!(!out_degrees_source.out_degrees().is_empty());
    assert_state("out_degrees_source", &out_degrees_source);
    let degrees_source = fresh();
    assert!(!degrees_source.degrees().is_empty());
    assert_state("degrees_source", &degrees_source);

    let collect_neighbors_source = fresh();
    assert!(
        collect_neighbors_source
            .collect_neighbors(EdgeDirection::Out)
            .is_ok()
    );
    assert_state("collect_neighbors_source", &collect_neighbors_source);
    let collect_neighbor_ids_source = fresh();
    assert!(
        collect_neighbor_ids_source
            .collect_neighbor_ids(EdgeDirection::Either)
            .is_ok()
    );
    assert_state("collect_neighbor_ids_source", &collect_neighbor_ids_source);
    let collect_edges_source = fresh();
    assert!(
        collect_edges_source
            .collect_edges(EdgeDirection::In)
            .is_ok()
    );
    assert_state("collect_edges_source", &collect_edges_source);

    let collect_neighbors_both_error_source = fresh();
    assert!(
        collect_neighbors_both_error_source
            .collect_neighbors(EdgeDirection::Both)
            .is_err()
    );
    assert_state(
        "collect_neighbors_both_error_source",
        &collect_neighbors_both_error_source,
    );
    let collect_neighbor_ids_both_error_source = fresh();
    assert!(
        collect_neighbor_ids_both_error_source
            .collect_neighbor_ids(EdgeDirection::Both)
            .is_err()
    );
    assert_state(
        "collect_neighbor_ids_both_error_source",
        &collect_neighbor_ids_both_error_source,
    );
    let collect_edges_both_error_source = fresh();
    assert!(
        collect_edges_both_error_source
            .collect_edges(EdgeDirection::Both)
            .is_err()
    );
    assert_state(
        "collect_edges_both_error_source",
        &collect_edges_both_error_source,
    );
}
