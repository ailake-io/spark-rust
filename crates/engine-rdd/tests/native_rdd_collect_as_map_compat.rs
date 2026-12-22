use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn collect_as_map_uses_last_value_for_duplicate_keys_across_partitions() {
    let source = Rdd::parallelize(
        vec![
            (1, "first"),
            (2, "b"),
            (1, "same_partition_last"),
            (1, "later_partition"),
        ],
        3,
    )
    .expect("pair RDD");
    let result = source.collect_as_map().expect("collectAsMap");
    assert_eq!(result.len(), 2);
    assert_eq!(result.get(&1), Some(&"later_partition"));
    assert_eq!(result.get(&2), Some(&"b"));
}

#[test]
fn collect_as_map_handles_empty_input_and_evaluates_lineage_as_an_action() {
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    assert!(
        empty
            .collect_as_map()
            .expect("empty collectAsMap")
            .is_empty()
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let source = Rdd::parallelize(vec![(1, "a"), (2, "b"), (3, "c")], 2)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_element.fetch_add(1, Ordering::SeqCst);
            pair
        });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let result = source.collect_as_map().expect("collectAsMap action");
    assert_eq!(result.len(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
