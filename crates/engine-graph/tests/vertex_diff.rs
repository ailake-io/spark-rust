use engine_graph::VertexRDD;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

fn oracle() -> serde_json::Value {
    serde_json::from_str(include_str!("fixtures/vertex_diff_4_3_0.json")).unwrap()
}

fn expected_rows(value: &serde_json::Value) -> Vec<(i64, i32)> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row[0].as_i64().unwrap(), row[1].as_i64().unwrap() as i32))
        .collect()
}

#[test]
fn diff_matches_spark_changed_intersection_and_other_values() {
    let expected = oracle();
    let left =
        VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20), (3, 30)])).partitioned_by_hash(2);
    let right =
        VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 99), (4, 40)])).partitioned_by_hash(3);
    let empty = VertexRDD::<i32>::from_map(BTreeMap::new()).partitioned_by_hash(2);
    for (name, result) in [
        ("forward", left.diff(&right)),
        ("reverse", right.diff(&left)),
        ("same", left.diff(&left)),
        ("empty_left", empty.diff(&right)),
        ("empty_right", left.diff(&empty)),
    ] {
        assert_eq!(result.collect(), expected_rows(&expected[name]), "{name}");
    }
    let diff = left.diff(&right);
    assert_eq!(
        diff.num_partitions(),
        expected["partition_counts"][2].as_u64().map(|n| n as usize)
    );
    assert_eq!(diff.lineage().last().unwrap(), "diff");
}

#[test]
fn diff_is_lazy_and_reuses_parent_cache_until_unpersist() {
    let expected = oracle();
    let counter = Rc::new(Cell::new(0));
    let observed = counter.clone();
    let left = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20), (3, 30)]))
        .partitioned_by_hash(2)
        .map_values(move |_, value| {
            observed.set(observed.get() + 1);
            *value
        });
    let right =
        VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 99), (4, 40)])).partitioned_by_hash(3);
    let mut counts = vec![counter.get()];
    left.cache();
    assert_eq!(left.count(), 3);
    counts.push(counter.get());
    let diff = left.diff(&right);
    counts.push(counter.get());
    assert_eq!(diff.collect(), expected_rows(&expected["cached_rows"]));
    counts.push(counter.get());
    left.unpersist();
    assert_eq!(diff.collect(), expected_rows(&expected["recomputed_rows"]));
    counts.push(counter.get());
    let wanted = expected["cache_evaluations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_u64().unwrap() as usize)
        .collect::<Vec<_>>();
    assert_eq!(counts, wanted);
}

#[test]
fn aliases_share_parent_cache_while_children_have_their_own_cache() {
    let counter = Rc::new(Cell::new(0));
    let observed = counter.clone();
    let left =
        VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)])).map_values(move |_, value| {
            observed.set(observed.get() + 1);
            *value
        });
    left.cache();
    left.count();
    let alias = left.clone();
    alias.count();
    assert_eq!(
        counter.get(),
        2,
        "same logical RDD cache must be shared by handles"
    );
    let child = left.map_values(|_, value| value + 1);
    child.cache();
    assert_eq!(child.collect(), [(1, 11), (2, 21)]);
    assert_eq!(counter.get(), 2);
    alias.unpersist();
    assert!(!left.is_cached());
    assert_eq!(child.collect(), [(1, 11), (2, 21)]);
    assert_eq!(counter.get(), 2, "child cache remains independent");
    child.unpersist();
    child.count();
    assert_eq!(counter.get(), 4);
}
