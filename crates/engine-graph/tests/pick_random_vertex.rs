use engine_graph::{Graph, GraphError};
use serde_json::Value;
use std::collections::BTreeMap;

#[test]
fn pick_random_vertex_matches_spark_contract_and_handles_empty_graph_safely() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/random_vertex_4_3_0.json")).unwrap();

    let small_ids: Vec<i64> = reference["small_vertex_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_i64().unwrap())
        .collect();
    let small = Graph::<String, i32>::try_new(
        small_ids.iter().map(|&id| (id, format!("v{id}"))),
        Vec::new(),
    )
    .unwrap();

    let oracle_counts: BTreeMap<i64, u64> = reference["small_counts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_u64().unwrap()))
        .collect();
    assert_eq!(
        oracle_counts.values().sum::<u64>(),
        reference["small_sample_count"].as_u64().unwrap()
    );
    assert!(
        oracle_counts
            .keys()
            .all(|id| small.vertices().contains_key(id))
    );

    let mut local_counts = BTreeMap::<i64, usize>::new();
    for _ in 0..5_000 {
        let vertex_id = small.pick_random_vertex().unwrap();
        assert!(small.vertices().contains_key(&vertex_id));
        *local_counts.entry(vertex_id).or_default() += 1;
    }
    assert_eq!(local_counts.len(), small_ids.len());
    assert!(
        local_counts
            .values()
            .all(|&count| (500..1_500).contains(&count))
    );

    let singleton = Graph::<String, i32>::try_new([(42, "only".to_owned())], Vec::new()).unwrap();
    assert!(
        reference["single_samples"]
            .as_array()
            .unwrap()
            .iter()
            .all(|id| id.as_i64() == Some(42))
    );
    for _ in 0..64 {
        assert_eq!(singleton.pick_random_vertex().unwrap(), 42);
    }

    let large_ids: Vec<_> = (0..reference["large_vertex_count"].as_i64().unwrap()).collect();
    let large = Graph::<(), ()>::try_new(large_ids.iter().map(|&id| (id, ())), Vec::new()).unwrap();
    assert!(
        reference["large_samples"]
            .as_array()
            .unwrap()
            .iter()
            .all(|id| large.vertices().contains_key(&id.as_i64().unwrap()))
    );
    for _ in 0..256 {
        let vertex_id = large.pick_random_vertex().unwrap();
        assert!(large.vertices().contains_key(&vertex_id));
    }

    let empty = Graph::<(), ()>::try_new([], Vec::new()).unwrap();
    let error = empty.pick_random_vertex().unwrap_err();
    assert_eq!(error, GraphError::EmptyGraph);
    assert_eq!(
        error.to_string(),
        "cannot pick a random vertex from an empty graph"
    );
}
