use engine_graph::{ActiveDirection, Edge, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_vertices(row: &Value) -> BTreeMap<i64, i32> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            (
                vertex[0].as_i64().unwrap(),
                vertex[1].as_i64().unwrap() as i32,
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
                edge[2].as_i64().unwrap() as i32,
            )
        })
        .collect();
    edges.sort();
    edges
}

fn assert_matches(row: &Value, graph: &Graph<i32, i32>) {
    assert_eq!(
        graph.vertices(),
        &expected_vertices(row),
        "vertices in {row}"
    );
    let mut edges: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    edges.sort();
    assert_eq!(edges, expected_edges(row), "edges in {row}");
}

fn sample_graph() -> Graph<i32, i32> {
    Graph::try_new(
        [(-2, 0), (0, 0), (1, 0), (2, 0), (3, 0), (9, 0)],
        vec![
            Edge::new(-2, 0, 10),
            Edge::new(0, 1, 11),
            Edge::new(1, 2, 12),
            Edge::new(2, 0, 13),
            Edge::new(2, 3, 14),
            Edge::new(3, 1, 15),
            Edge::new(0, 1, 16),
            Edge::new(3, 3, 17),
        ],
    )
    .unwrap()
}

#[test]
fn pregel_matches_spark_active_directions_limits_and_empty_message_rounds() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/pregel_4_3_0.json")).unwrap();
    let graph = sample_graph();

    for row in reference["directions"].as_array().unwrap() {
        let direction = match row["direction"].as_str().unwrap() {
            "Out" => ActiveDirection::Out,
            "In" => ActiveDirection::In,
            "Either" => ActiveDirection::Either,
            "Both" => ActiveDirection::Both,
            other => panic!("unexpected Spark direction {other}"),
        };
        let max_iterations = row["max_iterations"].as_i64().unwrap() as i32;
        let result = graph
            .pregel(
                1,
                max_iterations,
                direction,
                |_, attr, message| attr + message,
                |triplet| vec![(triplet.dst_id, 1)],
                |left, right| left + right,
            )
            .unwrap();
        assert_matches(row, &result);
    }

    let quiet = graph
        .pregel(
            7,
            5,
            ActiveDirection::Either,
            |_, attr, message| attr + message,
            |_| Vec::new(),
            |left, right| left + right,
        )
        .unwrap();
    assert_matches(&reference["quiet"], &quiet);

    let empty = Graph::<i32, i32>::try_new([], Vec::new()).unwrap();
    let empty_result = empty
        .pregel(
            7,
            5,
            ActiveDirection::Either,
            |_, attr, message| attr + message,
            |triplet| vec![(triplet.dst_id, 1)],
            |left, right| left + right,
        )
        .unwrap();
    assert_matches(&reference["empty"], &empty_result);

    for (limit, key) in [(0, "zero_error"), (-1, "negative_error")] {
        let error = graph
            .pregel(
                1,
                limit,
                ActiveDirection::Out,
                |_, attr, message| attr + message,
                |triplet| vec![(triplet.dst_id, 1)],
                |left, right| left + right,
            )
            .unwrap_err();
        assert_eq!(error, GraphError::InvalidPregelIterationCount(limit));
        let spark_message = reference[key].as_str().unwrap().split_once(':').unwrap().1;
        assert_eq!(error.to_string(), spark_message);
    }
}
