use engine_graph::{Edge, Graph, GraphError};
use serde_json::Value;

fn number(value: &Value) -> f64 {
    value
        .as_f64()
        .unwrap_or_else(|| match value.as_str().unwrap() {
            "NaN" => f64::NAN,
            "Infinity" => f64::INFINITY,
            "-Infinity" => f64::NEG_INFINITY,
            other => panic!("invalid reference number {other}"),
        })
}

fn assert_close(actual: f64, expected: f64, label: &str) {
    assert!(
        (actual - expected).abs() <= 1e-10 * expected.abs().max(1.0),
        "{label}: expected {expected}, got {actual}"
    );
}

fn input_graph() -> Graph<i32, i32> {
    Graph::try_new(
        [(1, 0), (2, 0), (3, 0), (4, 0)],
        vec![
            Edge::new(1, 2, 0),
            Edge::new(1, 3, 0),
            Edge::new(2, 3, 0),
            Edge::new(3, 1, 0),
            Edge::new(3, 4, 0),
        ],
    )
    .unwrap()
}

fn assert_matches(row: &Value, graph: &Graph<f64, f64>) {
    let label = row["case"].as_str().unwrap();
    let expected_vertices = row["vertices"].as_array().unwrap();
    assert_eq!(graph.vertex_count(), expected_vertices.len(), "{label}");
    for vertex in expected_vertices {
        let id = vertex[0].as_i64().unwrap();
        assert_close(
            graph.vertices()[&id],
            number(&vertex[1]),
            &format!("{label}, vertex {id}"),
        );
    }

    let mut actual_edges = graph.edges().iter().collect::<Vec<_>>();
    actual_edges.sort_by_key(|edge| (edge.src_id, edge.dst_id));
    let expected_edges = row["edges"].as_array().unwrap();
    assert_eq!(actual_edges.len(), expected_edges.len(), "{label}");
    for (actual, expected) in actual_edges.iter().zip(expected_edges) {
        let src_id = expected[0].as_i64().unwrap();
        let dst_id = expected[1].as_i64().unwrap();
        assert_eq!((actual.src_id, actual.dst_id), (src_id, dst_id), "{label}");
        assert_close(
            actual.attr,
            number(&expected[2]),
            &format!("{label}, edge {src_id}->{dst_id}"),
        );
    }
}

#[test]
fn continuing_page_rank_matches_spark_4_3_0() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/previous_pagerank_4_3_0.json")).unwrap();
    let input = input_graph();

    let previous = input.page_rank(2, 0.2).unwrap();
    let resumed = input.page_rank_with_previous(3, 0.2, &previous).unwrap();
    assert_matches(&rows[0], &resumed);

    let alternate_previous = Graph::try_new(
        [(10, 0.1), (20, 0.2), (30, 0.3), (40, 0.4)],
        vec![
            Edge::new(10, 20, 0.5),
            Edge::new(20, 30, 0.25),
            Edge::new(30, 10, 0.75),
            Edge::new(40, 10, 0.5),
        ],
    )
    .unwrap();
    let resumed_from_alternate = input
        .page_rank_with_previous(2, 0.15, &alternate_previous)
        .unwrap();
    assert_matches(&rows[1], &resumed_from_alternate);

    let empty = Graph::<i32, i32>::try_new(Vec::<(i64, i32)>::new(), Vec::new()).unwrap();
    let empty_previous = Graph::<f64, f64>::try_new(Vec::<(i64, f64)>::new(), Vec::new()).unwrap();
    let empty_result = empty
        .page_rank_with_previous(2, 0.15, &empty_previous)
        .unwrap();
    assert_matches(&rows[2], &empty_result);

    let short_previous =
        Graph::try_new([(99, 0.1), (100, 0.2)], vec![Edge::new(99, 100, 0.5)]).unwrap();
    let error = input
        .page_rank_with_previous(1, 0.15, &short_previous)
        .unwrap_err();
    assert_eq!(error.to_string(), rows[3]["message"].as_str().unwrap());
    assert!(matches!(
        error,
        GraphError::PageRankVertexCountMismatch {
            graph_vertices: 4,
            previous_graph_vertices: 2
        }
    ));
}

#[test]
fn continuing_page_rank_rejects_invalid_parameters() {
    let graph = input_graph();
    let previous = graph.page_rank(1, 0.15).unwrap();
    assert!(matches!(
        graph.page_rank_with_previous(0, 0.15, &previous),
        Err(GraphError::InvalidIterationCount)
    ));
    for reset_probability in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
        assert!(matches!(
            graph.page_rank_with_previous(1, reset_probability, &previous),
            Err(GraphError::InvalidResetProbability)
        ));
    }
}
