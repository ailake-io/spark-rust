use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn count_by_key_matches_spark_for_duplicates_across_partitions() {
    let pairs = Rdd::parallelize(
        vec![(1, "a"), (2, "b"), (1, "c"), (1, "d"), (2, "e"), (3, "f")],
        4,
    )
    .expect("pair RDD");
    let counts = pairs.count_by_key().expect("countByKey");
    assert_eq!(counts.len(), 3);
    assert_eq!(counts.get(&1), Some(&3));
    assert_eq!(counts.get(&2), Some(&2));
    assert_eq!(counts.get(&3), Some(&1));
}

#[test]
fn count_by_key_handles_empty_input_and_executes_lineage_as_an_action() {
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    assert!(empty.count_by_key().expect("empty countByKey").is_empty());

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c")], 2)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_element.fetch_add(1, Ordering::SeqCst);
            pair
        });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let counts = pairs.count_by_key().expect("countByKey action");
    assert_eq!(counts.get(&1), Some(&2));
    assert_eq!(counts.get(&2), Some(&1));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
