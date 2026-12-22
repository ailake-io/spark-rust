use engine_graph::{GraphError, VertexRDD};
use serde_json::Value;
use std::cell::Cell;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/vertex_rdd_from_pairs_4_3_0.json")).unwrap()
}

fn pairs(row: &Value, field: &str) -> Vec<(i64, i32)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

#[test]
fn from_pairs_matches_spark_deduplication_and_partition_metadata() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let input = pairs(&row, "input");
        if let Some(message) = row["message"].as_str() {
            let error = VertexRDD::from_pairs(input, 0).unwrap_err();
            assert_eq!(
                error,
                GraphError::InvalidVertexRddPartitionCount,
                "{label}: error"
            );
            assert_eq!(error.to_string(), message, "{label}: message");
            assert_eq!(row["exceptionClass"], "IllegalArgumentException");
            continue;
        }

        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let result = VertexRDD::from_pairs(input, partitions).unwrap();
        assert_eq!(result.collect(), pairs(&row, "vertices"), "{label}: values");
        assert_eq!(
            result.num_partitions(),
            Some(partitions),
            "{label}: partitions"
        );
        assert_eq!(
            row["hashPartitions"].as_u64().unwrap() as usize,
            partitions,
            "{label}: Spark HashPartitioner"
        );
    }
}

#[test]
fn from_pairs_consumes_local_input_during_construction() {
    let consumed = Rc::new(Cell::new(0));
    let observed = consumed.clone();
    let vertices = [(1, 10), (1, 11), (2, 20)].into_iter().map(move |pair| {
        observed.set(observed.get() + 1);
        pair
    });
    let result = VertexRDD::from_pairs(vertices, 2).unwrap();
    assert_eq!(consumed.get(), 3);
    assert_eq!(result.collect(), [(1, 10), (2, 20)]);
}
