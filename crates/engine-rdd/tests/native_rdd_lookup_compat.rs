use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn lookup_returns_all_duplicate_values_and_empty_for_missing_keys() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_pair = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_pair.fetch_add(1, Ordering::SeqCst);
            pair
        });

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(pairs.lookup(&2).expect("lookup found key"), vec!["b", "e"]);
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert!(pairs.lookup(&9).expect("lookup missing key").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn lookup_values_match_spark_but_local_executor_scans_all_partitioned_rows() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD");
    let partitioned = pairs.partition_by(4).expect("partitioned pair RDD");
    let values = partitioned.map_values(move |value| {
        calls_by_value.fetch_add(1, Ordering::SeqCst);
        value
    });

    assert_eq!(values.num_partitions(), 4);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        values.lookup(&2).expect("partitioned lookup"),
        vec!["b", "e"]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert!(
        values
            .lookup(&9)
            .expect("missing partitioned key")
            .is_empty()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn lookup_returns_empty_for_an_empty_pair_rdd() {
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    assert!(empty.lookup(&1).expect("empty lookup").is_empty());
}
