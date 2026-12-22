use engine_graph::VertexRDD;
use serde_json::Value;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "fixtures/vertex_rdd_aggregate_using_index_4_3_0.json"
    ))
    .unwrap()
}

fn rows(row: &Value, field: &str) -> Vec<(i64, i32)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

#[test]
fn aggregate_using_index_matches_spark_and_preserves_partition_metadata() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let base = VertexRDD::from_map(rows(&row, "base").into_iter().collect::<BTreeMap<_, _>>())
            .partitioned_by_hash(partitions);
        let result = base.aggregate_using_index(rows(&row, "messages"), i32::wrapping_add);

        assert_eq!(result.collect(), rows(&row, "vertices"), "{label}: values");
        assert_eq!(
            result.num_partitions(),
            Some(row["hashPartitions"].as_u64().unwrap() as usize),
            "{label}: retained index partition count"
        );
        assert_eq!(
            result.lineage().last().unwrap(),
            "aggregateUsingIndex",
            "{label}: lineage"
        );
    }
}

#[test]
fn aggregate_using_index_is_lazy_and_reuses_cached_index_vertices() {
    let evaluated = Rc::new(Cell::new(0));
    let observed = evaluated.clone();
    let indexed = VertexRDD::from_map(BTreeMap::from([(1, 0), (2, 0)]))
        .map_values(move |_, value| {
            observed.set(observed.get() + 1);
            *value
        })
        .partitioned_by_hash(2);
    indexed.cache();
    let result = indexed.aggregate_using_index([(1, 3), (1, 4), (9, 100)], i32::wrapping_add);

    assert_eq!(evaluated.get(), 0, "construction should remain lazy");
    assert!(!result.is_cached(), "result cache is independent");
    assert_eq!(result.collect(), [(1, 7)]);
    assert_eq!(evaluated.get(), 2);
    assert_eq!(result.collect(), [(1, 7)]);
    assert_eq!(evaluated.get(), 2, "cached index vertices should be reused");
    indexed.unpersist();
    assert_eq!(result.collect(), [(1, 7)]);
    assert_eq!(evaluated.get(), 4, "unpersist should permit recomputation");
}
