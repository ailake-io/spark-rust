use engine_graph::VertexRDD;
use serde_json::Value;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/vertex_rdd_left_join_4_3_0.json")).unwrap()
}

fn rows(row: &Value, field: &str) -> Vec<(i64, i32)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
        .collect()
}

fn mapped(_id: i64, old: &i32, update: Option<&i32>) -> i32 {
    update.map(|value| old * 100 + value).unwrap_or(-old)
}

#[test]
fn left_join_and_left_zip_join_match_spark_reference() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let base = VertexRDD::from_map(rows(&row, "base").into_iter().collect::<BTreeMap<_, _>>())
            .partitioned_by_hash(partitions);
        let updates = rows(&row, "updates");

        let result = if label.starts_with("vertex_rdd_") {
            let other = VertexRDD::from_map(updates.into_iter().collect::<BTreeMap<_, _>>())
                .partitioned_by_hash(partitions);
            base.left_zip_join(&other, mapped).unwrap()
        } else {
            base.left_join(updates, mapped)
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
                "leftZipJoin"
            } else {
                "leftJoin"
            },
            "{label}: lineage"
        );
    }
}

#[test]
fn left_join_consumes_pair_input_now_but_runs_callback_lazily() {
    let consumed = Rc::new(Cell::new(0));
    let observed_input = consumed.clone();
    let updates = [(1, 2), (1, 3)].into_iter().map(move |pair| {
        observed_input.set(observed_input.get() + 1);
        pair
    });
    let calls = Rc::new(Cell::new(0));
    let observed = calls.clone();
    let base = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)])).partitioned_by_hash(2);
    let result = base.left_join(updates, move |_, old, update| {
        observed.set(observed.get() + 1);
        update.map(|value| old * 100 + value).unwrap_or(-old)
    });

    assert_eq!(consumed.get(), 2, "input iterator should be consumed now");
    assert_eq!(calls.get(), 0, "callback should wait for an action");
    assert_eq!(result.collect(), [(1, 1003), (2, -20)]);
    assert_eq!(calls.get(), 2, "callback should visit every left vertex");
}

#[test]
fn left_zip_join_keeps_evaluation_lazy_and_reuses_cached_inputs() {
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
    let right = VertexRDD::from_map(BTreeMap::from([(1, 2)]))
        .map_values(move |_, value| {
            observed_right.set(observed_right.get() + 1);
            *value
        })
        .partitioned_by_hash(2);
    right.cache();

    let callbacks = Rc::new(Cell::new(0));
    let observed_callbacks = callbacks.clone();
    let result = left
        .left_zip_join(&right, move |_, old, update| {
            observed_callbacks.set(observed_callbacks.get() + 1);
            update.map(|value| old * 100 + value).unwrap_or(-old)
        })
        .unwrap();

    assert_eq!(left_evaluations.get(), 0);
    assert_eq!(right_evaluations.get(), 0);
    assert_eq!(callbacks.get(), 0, "construction should remain lazy");
    assert_eq!(result.collect(), [(1, 1002), (2, -20)]);
    assert_eq!(left_evaluations.get(), 2);
    assert_eq!(right_evaluations.get(), 1);
    assert_eq!(callbacks.get(), 2, "missing IDs must still reach callback");
    assert_eq!(result.collect(), [(1, 1002), (2, -20)]);
    assert_eq!(left_evaluations.get(), 2);
    assert_eq!(right_evaluations.get(), 1);
    assert_eq!(callbacks.get(), 4, "uncached output recomputes callback");
}
