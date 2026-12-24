use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn map_values_preserves_pair_order_partition_boundaries_and_lazy_actions() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD");
    let mapped = pairs.map_values(move |value| {
        calls_by_value.fetch_add(1, Ordering::SeqCst);
        value.to_uppercase()
    });

    assert_eq!(mapped.num_partitions(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        mapped.collect_partitions().expect("mapped partitions"),
        vec![
            vec![(1, "A".to_owned())],
            vec![(2, "B".to_owned()), (1, "C".to_owned())],
            vec![(3, "D".to_owned()), (2, "E".to_owned())],
        ]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert_eq!(mapped.count().expect("repeated mapValues action"), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn map_values_accepts_non_hashable_keys_and_preserves_empty_partitions() {
    let pairs =
        Rdd::parallelize(vec![(vec![1], 10), (vec![2], 20)], 2).expect("pairs with list keys");
    assert_eq!(
        pairs
            .map_values(|value| value + 1)
            .collect()
            .expect("mapValues accepts Vec keys"),
        vec![(vec![1], 11), (vec![2], 21)]
    );

    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    let mapped_empty = empty.map_values(|value| value + 1);
    assert_eq!(mapped_empty.num_partitions(), 4);
    assert_eq!(
        mapped_empty
            .collect_partitions()
            .expect("empty mapValues partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );
}

#[test]
fn map_values_preserves_spark_partition_pruning_for_lookup() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_value = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD");
    let partitioned = pairs.partition_by(4).expect("partitioned pair RDD");
    let mapped = partitioned.map_values(move |value| {
        calls_by_value.fetch_add(1, Ordering::SeqCst);
        value
    });

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(mapped.lookup(&2).expect("mapped lookup"), vec!["b", "e"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(mapped.lookup(&9).expect("missing mapped lookup").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}
