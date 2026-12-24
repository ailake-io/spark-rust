use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn values_preserves_pair_order_duplicates_partitions_and_lazy_actions() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_pair = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_pair.fetch_add(1, Ordering::SeqCst);
            pair
        });
    let values = pairs.values();

    assert_eq!(values.num_partitions(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        values.collect_partitions().expect("value partitions"),
        vec![vec!["a"], vec!["b", "c"], vec!["d", "e"]]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert_eq!(values.count().expect("repeated values action"), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn values_handles_empty_input_and_non_hashable_key_types() {
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    let empty_values = empty.values();
    assert_eq!(empty_values.num_partitions(), 4);
    assert_eq!(
        empty_values
            .collect_partitions()
            .expect("empty value partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );

    let list_key_pairs =
        Rdd::parallelize(vec![(vec![1], 10), (vec![2], 20)], 2).expect("list-key pair RDD");
    assert_eq!(
        list_key_pairs
            .values()
            .collect()
            .expect("values does not hash keys"),
        vec![10, 20]
    );
}
