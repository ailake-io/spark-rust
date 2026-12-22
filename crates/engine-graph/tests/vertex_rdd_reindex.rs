use engine_graph::{GraphError, VertexRDD};
use serde_json::Value;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/vertex_rdd_reindex_4_3_0.json")).unwrap()
}

fn vertices(row: &Value) -> BTreeMap<i64, i32> {
    let Some(pairs) = row["base"].as_array() else {
        return BTreeMap::from([(1, 10), (2, 20)]);
    };
    pairs
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

#[test]
fn reindex_matches_spark_4_3_0_requirement_failure() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let base = VertexRDD::from_map(vertices(&row));
        let filtered = base.filter(|_, _| true);
        let error = filtered.reindex().unwrap_err();
        assert_eq!(error, GraphError::VertexRddReindexFailed, "{label}: error");
        assert_eq!(
            error.to_string(),
            row["message"].as_str().unwrap(),
            "{label}: message"
        );
        assert_eq!(
            row["exceptionClass"].as_str().unwrap(),
            "IllegalArgumentException",
            "{label}: Spark exception class"
        );
    }
}

#[test]
fn failed_reindex_does_not_evaluate_its_parent() {
    let evaluations = Rc::new(Cell::new(0));
    let observed = evaluations.clone();
    let base = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)]))
        .map_values(move |_, value| {
            observed.set(observed.get() + 1);
            *value
        })
        .partitioned_by_hash(2);
    let filtered = base.filter(|_, _| true);

    assert_eq!(
        filtered.reindex().unwrap_err(),
        GraphError::VertexRddReindexFailed
    );
    assert_eq!(
        evaluations.get(),
        0,
        "Spark rejects the operation before an action"
    );
}
