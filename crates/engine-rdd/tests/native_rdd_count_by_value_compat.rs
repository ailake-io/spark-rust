use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn count_by_value_matches_spark_for_repeated_values_across_partitions() {
    let values = Rdd::parallelize(vec![1, 2, 1, 3, 2, 1, 4], 4).expect("source RDD");
    let counts = values.count_by_value().expect("countByValue");
    assert_eq!(counts.len(), 4);
    assert_eq!(counts.get(&1), Some(&3));
    assert_eq!(counts.get(&2), Some(&2));
    assert_eq!(counts.get(&3), Some(&1));
    assert_eq!(counts.get(&4), Some(&1));
}

#[test]
fn count_by_value_handles_empty_input_and_executes_lineage_as_an_action() {
    let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
    assert!(
        empty
            .count_by_value()
            .expect("empty countByValue")
            .is_empty()
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_element = Arc::clone(&calls);
    let values = Rdd::parallelize(vec![1, 2, 1, 3], 3)
        .expect("source RDD")
        .map(move |value| {
            calls_by_element.fetch_add(1, Ordering::SeqCst);
            value
        });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let counts = values.count_by_value().expect("countByValue action");
    assert_eq!(counts.get(&1), Some(&2));
    assert_eq!(counts.get(&2), Some(&1));
    assert_eq!(counts.get(&3), Some(&1));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}
