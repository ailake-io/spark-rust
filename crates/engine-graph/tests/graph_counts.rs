use engine_graph::{Edge, Graph};
use serde_json::Value;

#[test]
fn graph_counts_match_spark_and_include_isolated_and_parallel_data() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/graph_counts_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 2);
    let graph = Graph::try_new(
        [
            (-2, "negative"),
            (0, "zero"),
            (1, "one"),
            (9, "isolated"),
            (i64::MIN, "minimum"),
            (i64::MAX, "maximum"),
        ],
        vec![
            Edge::new(-2, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(0, 1, 3),
            Edge::new(1, 1, 4),
            Edge::new(i64::MIN, i64::MAX, 5),
        ],
    )
    .unwrap();
    assert_eq!(
        graph.num_vertices(),
        rows[0]["vertices"].as_u64().unwrap() as usize
    );
    assert_eq!(
        graph.num_edges(),
        rows[0]["edges"].as_u64().unwrap() as usize
    );
    assert_eq!(graph.vertex_count(), graph.num_vertices());
    assert_eq!(graph.edge_count(), graph.num_edges());

    let empty = Graph::<String, i32>::try_new([], Vec::new()).unwrap();
    assert_eq!(
        empty.num_vertices(),
        rows[1]["vertices"].as_u64().unwrap() as usize
    );
    assert_eq!(
        empty.num_edges(),
        rows[1]["edges"].as_u64().unwrap() as usize
    );
}
