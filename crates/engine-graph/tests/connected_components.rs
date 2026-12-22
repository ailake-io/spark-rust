use engine_graph::{Edge, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

fn rows() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/connected_components_4_3_0.json")).unwrap()
}

fn input(row: &Value) -> Graph<(), String> {
    Graph::try_new(
        row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_i64().unwrap(), ())),
        row["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge| {
                let src = edge[0].as_i64().unwrap();
                let dst = edge[1].as_i64().unwrap();
                Edge::new(src, dst, format!("{src}/{dst}"))
            })
            .collect(),
    )
    .unwrap()
}

#[test]
fn labels_for_all_iteration_limits_match_spark_graphx() {
    let cases = rows();
    assert_eq!(cases.len(), 21);
    for row in cases {
        let graph = input(&row);
        let limit = row["limit"].as_u64().unwrap() as usize;
        let output = graph.connected_components(limit).unwrap();
        let expected: BTreeMap<_, _> = row["labels"]
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap()))
            .collect();
        assert_eq!(
            output.vertices(),
            &expected,
            "{} maxIterations={limit}",
            row["graph"]
        );
        assert_eq!(
            output.edges(),
            graph.edges(),
            "edge payload/order {} maxIterations={limit}",
            row["graph"]
        );
    }
}

#[test]
fn zero_iteration_limit_is_rejected() {
    let graph = Graph::try_new([(1, ())], Vec::<Edge<()>>::new()).unwrap();
    assert!(matches!(
        graph.connected_components(0),
        Err(GraphError::InvalidIterationCount)
    ));
}
