use engine_graph::VertexRDD;
use serde_json::Value;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/vertex_rdd_inner_join_4_3_0.json")).unwrap()
}

fn rows(row: &Value, field: &str) -> Vec<(i64, i32)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

fn mapped(_id: i64, left: &i32, right: &i32) -> i32 {
    left * 100 + right
}

#[test]
fn inner_join_and_inner_zip_join_match_spark_reference() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let base = VertexRDD::from_map(rows(&row, "base").into_iter().collect::<BTreeMap<_, _>>())
            .partitioned_by_hash(partitions);
        let updates = rows(&row, "updates");

        let result = if label.starts_with("vertex_rdd_") {
            let other = VertexRDD::from_map(updates.into_iter().collect::<BTreeMap<_, _>>())
                .partitioned_by_hash(partitions);
            base.inner_zip_join(&other, mapped).unwrap()
        } else {
            base.inner_join(updates, mapped)
        };

        assert_eq!(result.collect(), rows(&row, "vertices"), "{label}: values");
        assert_eq!(
            result.num_partitions(),
            Some(row["hashPartitions"].as_u64().unwrap() as usize),
            "{label}: left partition metadata"
        );
        assert_eq!(
            result.lineage().last().unwrap(),
            if label.starts_with("vertex_rdd_") {
                "innerZipJoin"
            } else {
                "innerJoin"
            },
            "{label}: lineage"
        );
    }
}

#[test]
fn inner_join_consumes_pair_input_now_but_maps_only_matches_lazily() {
    let consumed = Rc::new(Cell::new(0));
    let observed_input = consumed.clone();
    let updates = [(1, 2), (1, 3), (9, 90)].into_iter().map(move |pair| {
        observed_input.set(observed_input.get() + 1);
        pair
    });
    let callbacks = Rc::new(Cell::new(0));
    let observed_callbacks = callbacks.clone();
    let base = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)])).partitioned_by_hash(2);
    let result = base.inner_join(updates, move |id, left, right| {
        observed_callbacks.set(observed_callbacks.get() + 1);
        id as i32 + left * 100 + right
    });

    assert_eq!(consumed.get(), 3, "input iterator should be consumed now");
    assert_eq!(callbacks.get(), 0, "callback should wait for an action");
    assert_eq!(result.collect(), [(1, 1004)]);
    assert_eq!(callbacks.get(), 1, "only matching IDs reach the callback");
}

#[test]
fn inner_zip_join_is_lazy_and_reuses_cached_inputs() {
    let left_evaluations = Rc::new(Cell::new(0));
    let observed_left = left_evaluations.clone();
    let left = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)]))
        .map_values(move |_, value| {
            observed_left.set(observed_left.get() + 1);
            *value
        })
        .partitioned_by_hash(2);
    left.cache();

    let right_evaluations = Rc::new(Cell::new(0));
    let observed_right = right_evaluations.clone();
    let right = VertexRDD::from_map(BTreeMap::from([(1, 2), (9, 90)]))
        .map_values(move |_, value| {
            observed_right.set(observed_right.get() + 1);
            *value
        })
        .partitioned_by_hash(2);
    right.cache();

    let callbacks = Rc::new(Cell::new(0));
    let observed_callbacks = callbacks.clone();
    let result = left
        .inner_zip_join(&right, move |_, left, right| {
            observed_callbacks.set(observed_callbacks.get() + 1);
            left * 100 + right
        })
        .unwrap();

    assert_eq!(left_evaluations.get(), 0);
    assert_eq!(right_evaluations.get(), 0);
    assert_eq!(callbacks.get(), 0, "construction should remain lazy");
    assert_eq!(result.collect(), [(1, 1002)]);
    assert_eq!(left_evaluations.get(), 2);
    assert_eq!(right_evaluations.get(), 2);
    assert_eq!(callbacks.get(), 1);
    assert_eq!(result.collect(), [(1, 1002)]);
    assert_eq!(left_evaluations.get(), 2);
    assert_eq!(right_evaluations.get(), 2);
    assert_eq!(callbacks.get(), 2, "uncached output recomputes callback");
}
