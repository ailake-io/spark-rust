use engine_graph::VertexRDD;
use serde_json::Value;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/vertex_rdd_minus_4_3_0.json")).unwrap()
}

fn rows(row: &Value, field: &str) -> Vec<(i64, i32)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

fn vertex_map(values: Vec<(i64, i32)>) -> BTreeMap<i64, i32> {
    values.into_iter().collect()
}

#[test]
fn vertex_rdd_minus_matches_spark_overloads_and_edge_cases() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let base = VertexRDD::from_map(vertex_map(rows(&row, "base")))
            .partitioned_by_hash(row["partitions"].as_u64().unwrap() as usize);
        let other_rows = rows(&row, "other");
        let result = if row["otherIsVertexRDD"].as_bool().unwrap() {
            let other = VertexRDD::from_map(vertex_map(other_rows));
            base.minus(&other)
        } else {
            base.minus_ids(other_rows.iter().map(|(id, _)| *id))
        };

        assert_eq!(
            result.collect(),
            rows(&row, "vertices"),
            "{label}: vertices"
        );
        assert_eq!(
            result.num_partitions(),
            Some(row["hashPartitions"].as_u64().unwrap() as usize),
            "{label}: retained partitioner"
        );
        assert_eq!(
            result.lineage().last().unwrap(),
            "minus",
            "{label}: lineage"
        );
    }
}

#[test]
fn vertex_rdd_minus_is_lazy_and_reuses_cached_parent_values() {
    let evaluated = Rc::new(Cell::new(0));
    let observed = evaluated.clone();
    let base = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20), (3, 30)]))
        .map_values(move |_, value| {
            observed.set(observed.get() + 1);
            *value
        })
        .partitioned_by_hash(3);
    base.cache();
    let other = VertexRDD::from_map(BTreeMap::from([(2, 200)]));
    let difference = base.minus(&other);

    assert_eq!(evaluated.get(), 0, "minus should remain lazy");
    assert!(
        !difference.is_cached(),
        "the child has an independent cache"
    );
    assert_eq!(difference.collect(), [(1, 10), (3, 30)]);
    assert_eq!(evaluated.get(), 3);
    assert_eq!(difference.collect(), [(1, 10), (3, 30)]);
    assert_eq!(evaluated.get(), 3, "cached parent values should be reused");
    base.unpersist();
    assert_eq!(difference.collect(), [(1, 10), (3, 30)]);
    assert_eq!(
        evaluated.get(),
        6,
        "unpersist should allow parent recomputation"
    );
}
