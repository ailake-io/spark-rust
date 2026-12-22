use engine_rdd::Rdd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn keys_preserves_partition_layout_order_duplicates_and_lazy_actions() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_by_pair = Arc::clone(&calls);
    let pairs = Rdd::parallelize(vec![(1, "a"), (2, "b"), (1, "c"), (3, "d"), (2, "e")], 3)
        .expect("pair RDD")
        .map(move |pair| {
            calls_by_pair.fetch_add(1, Ordering::SeqCst);
            pair
        });
    let keys = pairs.keys();

    assert_eq!(keys.num_partitions(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        keys.collect_partitions().expect("key partitions"),
        vec![vec![1], vec![2, 1], vec![3, 2]]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert_eq!(keys.count().expect("repeated key action"), 5);
    assert_eq!(calls.load(Ordering::SeqCst), 10);
}

#[test]
fn keys_handles_empty_input_and_non_hashable_key_types() {
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 4).expect("empty pair RDD");
    let empty_keys = empty.keys();
    assert_eq!(empty_keys.num_partitions(), 4);
    assert_eq!(
        empty_keys
            .collect_partitions()
            .expect("empty key partitions"),
        vec![vec![], vec![], vec![], vec![]]
    );

    let list_key_pairs =
        Rdd::parallelize(vec![(vec![1], 10), (vec![2], 20)], 2).expect("pairs with list keys");
    assert_eq!(
        list_key_pairs
            .keys()
            .collect()
            .expect("keys supports non-hashable key type"),
        vec![vec![1], vec![2]]
    );
}
