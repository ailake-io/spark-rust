use engine_graph::{Edge, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_vertices(row: &Value) -> BTreeMap<i64, i64> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            (
                vertex[0].as_i64().unwrap(),
                vertex[1].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect()
}

fn expected_edges(row: &Value) -> Vec<(i64, i64, i32)> {
    let mut edges: Vec<_> = row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            (
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect();
    edges.sort();
    edges
}

fn assert_matches(row: &Value, graph: &Graph<i64, i32>) {
    assert_eq!(
        graph.vertices(),
        &expected_vertices(row),
        "vertex mismatch in {}",
        row["name"]
    );
    let mut edges: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    edges.sort();
    assert_eq!(
        edges,
        expected_edges(row),
        "edge mismatch in {}",
        row["name"]
    );
}

#[test]
fn strongly_connected_components_match_spark_iteration_bounds_and_validation() {
    let reference: Value = serde_json::from_str(include_str!(
        "fixtures/strongly_connected_components_4_3_0.json"
    ))
    .unwrap();
    let graph = Graph::try_new(
        [
            (-10, "source"),
            (0, "a0"),
            (1, "a1"),
            (2, "a2"),
            (3, "bridge1"),
            (4, "bridge2"),
            (5, "b0"),
            (6, "b1"),
            (7, "b2"),
            (8, "sink"),
            (9, "self"),
            (10, "isolated"),
            (i64::MIN, "minimum"),
            (i64::MAX, "maximum"),
        ],
        vec![
            Edge::new(-10, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(1, 2, 3),
            Edge::new(2, 0, 4),
            Edge::new(2, 3, 5),
            Edge::new(3, 4, 6),
            Edge::new(4, 5, 7),
            Edge::new(5, 6, 8),
            Edge::new(6, 7, 9),
            Edge::new(7, 5, 10),
            Edge::new(7, 8, 11),
            Edge::new(0, 1, 12),
            Edge::new(9, 9, 14),
            Edge::new(i64::MIN, i64::MAX, 13),
        ],
    )
    .unwrap();

    for row in reference["iterations"].as_array().unwrap() {
        let iterations: i32 = row["name"]
            .as_str()
            .unwrap()
            .strip_prefix("iterations_")
            .unwrap()
            .parse()
            .unwrap();
        let result = graph.strongly_connected_components(iterations).unwrap();
        assert_matches(row, &result);
    }

    let empty = Graph::<String, i32>::try_new([], Vec::new()).unwrap();
    let empty_result = empty.strongly_connected_components(1).unwrap();
    assert_matches(&reference["empty"], &empty_result);

    let zero_message = reference["zero_error"]
        .as_str()
        .unwrap()
        .split_once(':')
        .unwrap()
        .1;
    for iterations in [0, -1] {
        let error = graph.strongly_connected_components(iterations).unwrap_err();
        assert_eq!(
            error,
            GraphError::InvalidStronglyConnectedIterationCount(iterations)
        );
        assert_eq!(
            error.to_string(),
            zero_message.replace("got 0", &format!("got {iterations}"))
        );
    }
}
