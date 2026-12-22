use engine_graph::{Edge, Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

fn rows() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/label_propagation_4_3_0.json")).unwrap()
}
fn graph(row: &Value) -> Graph<(), String> {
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
                let s = edge[0].as_i64().unwrap();
                let d = edge[1].as_i64().unwrap();
                Edge::new(s, d, "edge".to_owned())
            })
            .collect(),
    )
    .unwrap()
}
fn expected(row: &Value) -> BTreeMap<i64, i64> {
    row["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap()))
        .collect()
}

#[test]
fn labels_and_edge_payloads_match_spark_for_measured_graphs() {
    let cases = rows();
    assert_eq!(cases.len(), 45);
    for row in cases {
        let input = graph(&row);
        let output = input
            .label_propagation(row["steps"].as_u64().unwrap() as usize)
            .unwrap();
        assert_eq!(
            output.vertices(),
            &expected(&row),
            "{} steps={}",
            row["graph"],
            row["steps"]
        );
        assert_eq!(output.edges(), input.edges());
    }
}

#[test]
fn zero_steps_are_rejected() {
    let graph = Graph::try_new([(1, ())], Vec::<Edge<()>>::new()).unwrap();
    assert!(matches!(
        graph.label_propagation(0),
        Err(GraphError::InvalidIterationCount)
    ));
}

#[test]
fn tied_local_votes_use_smallest_id_as_the_documented_local_extension() {
    let center = 999_999;
    let labels = [101, 1_001, 10_001];
    let graph = Graph::try_new(
        std::iter::once((center, ())).chain(labels.into_iter().map(|id| (id, ()))),
        labels
            .into_iter()
            .map(|id| Edge::new(center, id, ()))
            .collect(),
    )
    .unwrap();
    let output = graph.label_propagation(1).unwrap();
    // Spark's hash-map maxBy chose 10_001 in the cross-partition oracle
    // probe for the same star. The local API's stable choice is 101.
    assert_eq!(output.vertices()[&center], 101);
}
